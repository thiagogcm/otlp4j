package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.Component;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.SharedComponents;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.SignalPair;
import dev.nthings.otlp4j.service.internal.FanOutConsumer;
import dev.nthings.otlp4j.service.internal.RoutedConsumers;
import dev.nthings.otlp4j.service.validation.Diagnostic;
import dev.nthings.otlp4j.service.validation.DiagnosticCode;
import dev.nthings.otlp4j.service.validation.GraphValidationException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/// Turns a builder's registrations and pipelines into a [GatewayRuntime].
///
/// A gateway's shape is fixed by its pipelines: each is a chain from its sources, through its
/// processors, to its sinks. Pipelines meet only where they share a component: a receiver feeding
/// several of them, an exporter ending several of them, or a connector that is a sink of one and a
/// source of another. The compiler therefore needs no general graph. It validates the pipelines,
/// orders them so a pipeline is built after every pipeline its connectors feed, and builds each chain
/// from its sinks back to its head, so every component is created after everything downstream of it.
///
/// That creation order is the runtime's start order, and its reverse is the flush and shutdown order.
///
/// Validation reports every problem in one [GraphValidationException] before any component is
/// created. A handle can only name a registered component of the right kind, so what is left to
/// validate is what the types cannot express: endpoint presence, signal support, connector usage,
/// unreferenced components, and connector cycles.
final class GatewayCompiler {

    private final List<ComponentHandle> components;
    private final List<PipelineSpec> pipelines;

    GatewayCompiler(List<ComponentHandle> components, List<PipelineSpec> pipelines) {
        this.components = components;
        this.pipelines = pipelines;
    }

    GatewayRuntime compile(ServiceOptions options, ComponentContext base) {
        var diagnostics = new ArrayList<Diagnostic>();
        validatePipelines(diagnostics);
        validateConnectors(diagnostics);
        reportUnreferenced(diagnostics);
        var downstreamFirst = orderDownstreamFirst(diagnostics);
        if (!diagnostics.isEmpty()) {
            throw new GraphValidationException(diagnostics);
        }

        var assembly = new Assembly(base);
        try {
            downstreamFirst.forEach(assembly::build);
            assembly.buildReceivers();
        } catch (Error | RuntimeException failure) {
            // A factory that returned a component may have acquired resources; release them all.
            try {
                new GatewayRuntime(pipelines, options, assembly.created)
                        .shutdown(options.shutdownDeadline()).toCompletableFuture().join();
            } catch (Error | RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        return new GatewayRuntime(pipelines, options, assembly.created);
    }

    // ---- validation -------------------------------------------------------------------------------

    private void validatePipelines(List<Diagnostic> diagnostics) {
        for (var pipeline : pipelines) {
            var pid = pipeline.id();
            var signal = pipeline.signal();
            if (pipeline.sources().isEmpty() && pipeline.processors().isEmpty() && pipeline.sinks().isEmpty()) {
                diagnostics.add(Diagnostic.ofPipeline(DiagnosticCode.EMPTY_PIPELINE, "pipeline is empty", pid));
                continue;
            }
            if (pipeline.sources().isEmpty()) {
                diagnostics.add(Diagnostic.ofPipeline(
                        DiagnosticCode.PIPELINE_NO_RECEIVERS, "pipeline has no receivers", pid));
            }
            if (pipeline.sinks().isEmpty()) {
                diagnostics.add(Diagnostic.ofPipeline(
                        DiagnosticCode.PIPELINE_NO_EXPORTERS, "pipeline has no exporters", pid));
            }
            for (var source : pipeline.sources()) {
                if (source instanceof ReceiverHandle receiver && !receiver.supports(signal)) {
                    diagnostics.add(Diagnostic.of(DiagnosticCode.RECEIVER_SIGNAL_UNSUPPORTED,
                            "receiver " + receiver + " does not support " + signal, receiver.id(), pid));
                }
            }
            for (var sink : pipeline.sinks()) {
                if (sink instanceof ExporterHandle exporter && !exporter.supports(signal)) {
                    diagnostics.add(Diagnostic.of(DiagnosticCode.EXPORTER_SIGNAL_UNSUPPORTED,
                            "exporter " + exporter + " does not support " + signal, exporter.id(), pid));
                }
            }
            var seen = new HashSet<ProcessorHandle>();
            for (var processor : pipeline.processors()) {
                if (!seen.add(processor)) {
                    diagnostics.add(Diagnostic.of(DiagnosticCode.DUPLICATE_PROCESSOR_IN_PIPELINE,
                            "processor " + processor + " appears more than once in this pipeline",
                            processor.id(), pid));
                } else if (!processor.supports(signal)) {
                    diagnostics.add(Diagnostic.of(DiagnosticCode.PROCESSOR_SIGNAL_UNSUPPORTED,
                            "processor " + processor + " does not support " + signal, processor.id(), pid));
                }
            }
        }
    }

    /// A connector must be a sink somewhere and a source somewhere, and those uses must add up to one
    /// supported signal pair, because one connector instance bridges exactly one pair.
    private void validateConnectors(List<Diagnostic> diagnostics) {
        for (var component : components) {
            if (!(component instanceof ConnectorHandle connector)) {
                continue;
            }
            var inputs = new LinkedHashSet<SignalDescriptor<?>>();
            var outputs = new LinkedHashSet<SignalDescriptor<?>>();
            for (var pipeline : pipelines) {
                if (pipeline.sinks().contains(connector)) {
                    inputs.add(pipeline.signal());
                }
                if (pipeline.sources().contains(connector)) {
                    outputs.add(pipeline.signal());
                }
            }
            if (inputs.isEmpty() && outputs.isEmpty()) {
                continue; // reported as an unreferenced component
            }
            if (outputs.isEmpty()) {
                diagnostics.add(Diagnostic.ofComponent(DiagnosticCode.CONNECTOR_USED_AS_EXPORTER_ONLY,
                        "connector " + connector + " is routed as an exporter but never as a receiver",
                        connector.id()));
                continue;
            }
            if (inputs.isEmpty()) {
                diagnostics.add(Diagnostic.ofComponent(DiagnosticCode.CONNECTOR_USED_AS_RECEIVER_ONLY,
                        "connector " + connector + " is routed as a receiver but never as an exporter",
                        connector.id()));
                continue;
            }
            for (var from : inputs) {
                for (var to : outputs) {
                    if (!connector.supportedPairs().contains(new SignalPair<>(from, to))) {
                        diagnostics.add(Diagnostic.ofComponent(DiagnosticCode.CONNECTOR_PAIR_UNSUPPORTED,
                                "connector " + connector + " does not support the pair " + from + " -> " + to,
                                connector.id()));
                    }
                }
            }
            if (inputs.size() > 1 || outputs.size() > 1) {
                diagnostics.add(Diagnostic.ofComponent(DiagnosticCode.CONNECTOR_MULTIPLE_DISTINCT_PAIRS,
                        "connector " + connector + " bridges more than one distinct signal pair (inputs "
                                + inputs + ", outputs " + outputs + "); one connector bridges one pair, so "
                                + "register a connector per pair",
                        connector.id()));
            }
        }
    }

    private void reportUnreferenced(List<Diagnostic> diagnostics) {
        var referenced = new HashSet<Object>();
        for (var pipeline : pipelines) {
            referenced.addAll(pipeline.sources());
            referenced.addAll(pipeline.processors());
            referenced.addAll(pipeline.sinks());
        }
        for (var component : components) {
            if (!referenced.contains(component)) {
                diagnostics.add(Diagnostic.ofComponent(DiagnosticCode.ORPHANED_COMPONENT,
                        "component " + component + " is configured but never referenced", component.id()));
            }
        }
    }

    /// Orders the pipelines so that each follows every pipeline its connectors feed, and reports a
    /// connector that would route a pipeline back into one that already feeds it.
    private List<PipelineSpec> orderDownstreamFirst(List<Diagnostic> diagnostics) {
        var order = new ArrayList<PipelineSpec>(pipelines.size());
        var settled = new HashMap<PipelineId, Boolean>();
        for (var pipeline : pipelines) {
            visit(pipeline, settled, order, diagnostics);
        }
        return order;
    }

    private void visit(
            PipelineSpec pipeline,
            Map<PipelineId, Boolean> settled,
            List<PipelineSpec> order,
            List<Diagnostic> diagnostics) {
        if (settled.putIfAbsent(pipeline.id(), Boolean.FALSE) != null) {
            return;
        }
        for (var sink : pipeline.sinks()) {
            if (!(sink instanceof ConnectorHandle connector)) {
                continue;
            }
            for (var fed : pipelines) {
                if (!fed.sources().contains(connector)) {
                    continue;
                }
                if (Boolean.FALSE.equals(settled.get(fed.id()))) {
                    diagnostics.add(Diagnostic.of(DiagnosticCode.CYCLE_DETECTED,
                            "connector " + connector + " routes pipeline " + pipeline.id() + " into pipeline "
                                    + fed.id() + ", which already feeds it",
                            connector.id(), pipeline.id()));
                } else {
                    visit(fed, settled, order, diagnostics);
                }
            }
        }
        settled.put(pipeline.id(), Boolean.TRUE);
        order.add(pipeline);
    }

    // ---- instantiation ----------------------------------------------------------------------------

    /// The components of one build, created sinks first. Every consumer a component is handed passes
    /// through [SignalConsumer#guarded], so a failing component yields a rejection, not an exception.
    private final class Assembly {

        private record ExporterFacet(ExporterHandle exporter, SignalDescriptor<?> signal) {}

        private final ComponentContext base;
        private final Map<ComponentKind, SharedComponents> shared = new EnumMap<>(ComponentKind.class);
        private final List<ComponentRef> created = new ArrayList<>();
        private final Map<PipelineId, SignalConsumer<?>> heads = new HashMap<>();
        private final Map<ExporterFacet, SignalConsumer<?>> exporters = new HashMap<>();
        private final Map<ConnectorHandle, SignalConsumer<?>> connectors = new HashMap<>();

        Assembly(ComponentContext base) {
            this.base = base;
        }

        /// Builds one pipeline from its sinks back to its head. Every pipeline its connectors feed is
        /// already built.
        void build(PipelineSpec pipeline) {
            var signal = pipeline.signal();
            var sinks = new ArrayList<SignalConsumer<?>>(pipeline.sinks().size());
            for (var sink : pipeline.sinks()) {
                sinks.add(switch (sink) {
                    case ExporterHandle exporter -> exporter(exporter, signal);
                    case ConnectorHandle connector -> connector(connector, signal);
                });
            }
            var next = fanOut(sinks);
            for (var processor : pipeline.processors().reversed()) {
                next = processor(processor, signal, next);
            }
            heads.put(pipeline.id(), next);
        }

        /// Creates every receiver last, routing each signal to the heads of the pipelines it feeds.
        void buildReceivers() {
            for (var component : components) {
                if (!(component instanceof ReceiverHandle receiver)) {
                    continue;
                }
                var routes = new LinkedHashMap<SignalDescriptor<?>, SignalConsumer<?>>();
                for (var pipeline : pipelines) {
                    if (pipeline.sources().contains(receiver)) {
                        routes.computeIfAbsent(pipeline.signal(), signal -> headsFedBy(receiver, signal));
                    }
                }
                var built = receiver.create(context(receiver), new RoutedConsumers(routes));
                created.add(new ComponentRef(ComponentKind.RECEIVER, receiver.id(), built));
            }
        }

        /// One exporter per handle and signal, shared by every pipeline of that signal naming it.
        private SignalConsumer<?> exporter(ExporterHandle handle, SignalDescriptor<?> signal) {
            var facet = new ExporterFacet(handle, signal);
            var existing = exporters.get(facet);
            if (existing == null) {
                existing = createExporter(handle, signal);
                exporters.put(facet, existing);
            }
            return existing;
        }

        private <T> SignalConsumer<T> createExporter(ExporterHandle handle, SignalDescriptor<T> signal) {
            Exporter<T> exporter = handle.create(context(handle), signal);
            return register(handle, exporter, exporter, signal);
        }

        /// One processor per handle and pipeline.
        private <T> SignalConsumer<T> processor(
                ProcessorHandle handle, SignalDescriptor<T> signal, SignalConsumer<?> next) {
            Processor<T> processor = handle.create(context(handle), signal, GatewayCompiler.<T>typed(next));
            return register(handle, processor, processor, signal);
        }

        /// One connector per handle, emitting into the heads of the pipelines it is a source of.
        private SignalConsumer<?> connector(ConnectorHandle handle, SignalDescriptor<?> from) {
            var existing = connectors.get(handle);
            if (existing == null) {
                @Nullable SignalDescriptor<?> to = null;
                for (var pipeline : pipelines) {
                    if (pipeline.sources().contains(handle)) {
                        to = pipeline.signal();
                    }
                }
                if (to == null) {
                    throw new IllegalStateException("connector " + handle + " feeds no pipeline");
                }
                existing = createConnector(handle, from, to);
                connectors.put(handle, existing);
            }
            return existing;
        }

        private <I, O> SignalConsumer<I> createConnector(
                ConnectorHandle handle, SignalDescriptor<I> from, SignalDescriptor<O> to) {
            Connector<I> connector = handle.create(
                    context(handle), new SignalPair<>(from, to), GatewayCompiler.<O>typed(headsFedBy(handle, to)));
            return register(handle, connector, connector, from);
        }

        private SignalConsumer<?> headsFedBy(PipelineSource source, SignalDescriptor<?> signal) {
            var fed = new ArrayList<SignalConsumer<?>>();
            for (var pipeline : pipelines) {
                if (pipeline.signal() == signal && pipeline.sources().contains(source)) {
                    fed.add(heads.get(pipeline.id()));
                }
            }
            return fanOut(fed);
        }

        private <T> SignalConsumer<T> register(
                ComponentHandle handle, Component component, SignalConsumer<T> consumer, SignalDescriptor<T> signal) {
            created.add(new ComponentRef(handle.kind(), handle.id(), component));
            return SignalConsumer.guarded(consumer, new Provenance(handle.id(), handle.kind(), signal));
        }

        private CreateContext context(ComponentHandle handle) {
            return new CreateContext(
                    handle.id(), base, shared.computeIfAbsent(handle.kind(), kind -> new SharedComponents()));
        }
    }

    /// Delivers to every distinct consumer in `consumers`. A nested fan-out is flattened first, so a
    /// consumer reached through two pipelines that share no processor still receives a payload once.
    private static SignalConsumer<?> fanOut(List<SignalConsumer<?>> consumers) {
        Set<SignalConsumer<?>> peers = new LinkedHashSet<>();
        for (var consumer : consumers) {
            if (consumer instanceof FanOutConsumer<?> nested) {
                peers.addAll(nested.peers());
            } else {
                peers.add(consumer);
            }
        }
        return peers.size() == 1 ? peers.iterator().next() : fanOutTyped(peers);
    }

    private static <T> SignalConsumer<T> fanOutTyped(Set<SignalConsumer<?>> peers) {
        var typed = new ArrayList<SignalConsumer<T>>(peers.size());
        for (var peer : peers) {
            typed.add(GatewayCompiler.<T>typed(peer));
        }
        return new FanOutConsumer<>(typed);
    }

    /// Restores the payload type of a consumer held in a signal-keyed collection. Validation has
    /// already matched every producer to consumers of its own signal.
    @SuppressWarnings("unchecked")
    private static <T> SignalConsumer<T> typed(SignalConsumer<?> consumer) {
        return (SignalConsumer<T>) consumer;
    }
}
