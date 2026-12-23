package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.Component;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.SharedComponents;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.SignalPair;
import dev.nthings.otlp4j.service.internal.FanOutConsumer;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/// Creates the components of a validated [Topology], each after everything downstream of it, because a
/// component is handed the consumer it feeds.
///
/// Every consumer passes through [SignalConsumer#guarded], so a component that fails answers with a
/// rejection instead of an exception.
final class GraphAssembler {

    private record ExporterFacet(ExporterHandle exporter, SignalDescriptor<?> signal) {}

    private final Topology topology;
    private final ComponentContext base;
    private final Map<ComponentKind, SharedComponents> shared = new EnumMap<>(ComponentKind.class);
    private final List<ComponentRef> created = new ArrayList<>();
    private final Map<PipelineId, SignalConsumer<?>> heads = new HashMap<>();
    private final Map<ExporterFacet, SignalConsumer<?>> exporters = new HashMap<>();
    private final Map<ConnectorHandle, SignalConsumer<?>> connectors = new HashMap<>();

    GraphAssembler(Topology topology, ComponentContext base) {
        this.topology = topology;
        this.base = base;
    }

    /// The components created so far, also after [#assemble()] has failed.
    List<ComponentRef> created() {
        return created;
    }

    void assemble() {
        topology.downstreamFirst().forEach(this::pipeline);
        topology.components(ReceiverHandle.class).forEach(this::receiver);
    }

    private void pipeline(PipelineSpec pipeline) {
        var signal = pipeline.signal();
        var next = fanOut(pipeline.sinks().stream().<SignalConsumer<?>>map(sink -> switch (sink) {
            case ExporterHandle exporter -> exporter(exporter, signal);
            case ConnectorHandle connector -> connector(connector, signal);
        }).toList());
        for (var processor : pipeline.processors().reversed()) {
            next = processor(processor, signal, next);
        }
        heads.put(pipeline.id(), next);
    }

    private void receiver(ReceiverHandle receiver) {
        var consumers = SignalConsumers.builder();
        topology.fedBy(receiver).stream().map(PipelineSpec::signal).distinct()
                .forEach(signal -> route(receiver, signal, consumers));
        created.add(new ComponentRef(receiver.key(), receiver.create(context(receiver), consumers.build())));
    }

    private <T> void route(ReceiverHandle receiver, SignalDescriptor<T> signal, SignalConsumers.Builder consumers) {
        consumers.add(signal, typed(headsFedBy(receiver, signal)));
    }

    /// One exporter per handle and signal, shared by every pipeline of that signal that ends in it.
    private SignalConsumer<?> exporter(ExporterHandle handle, SignalDescriptor<?> signal) {
        return exporters.computeIfAbsent(new ExporterFacet(handle, signal), _ -> createExporter(handle, signal));
    }

    private <T> SignalConsumer<T> createExporter(ExporterHandle handle, SignalDescriptor<T> signal) {
        return register(handle, handle.create(context(handle), signal), signal);
    }

    /// One processor per handle and pipeline.
    private <T> SignalConsumer<T> processor(
            ProcessorHandle handle, SignalDescriptor<T> signal, SignalConsumer<?> next) {
        return register(handle, handle.create(context(handle), signal, GraphAssembler.<T>typed(next)), signal);
    }

    /// One connector per handle. The pipelines it feeds share one signal, as [GraphValidator] checks.
    private SignalConsumer<?> connector(ConnectorHandle handle, SignalDescriptor<?> from) {
        return connectors.computeIfAbsent(handle,
                _ -> createConnector(handle, from, topology.fedBy(handle).getFirst().signal()));
    }

    private <I, O> SignalConsumer<I> createConnector(
            ConnectorHandle handle, SignalDescriptor<I> from, SignalDescriptor<O> to) {
        Connector<I> connector = handle.create(
                context(handle), new SignalPair<>(from, to), GraphAssembler.<O>typed(headsFedBy(handle, to)));
        return register(handle, connector, from);
    }

    private SignalConsumer<?> headsFedBy(PipelineSource source, SignalDescriptor<?> signal) {
        return fanOut(topology.fedBy(source).stream()
                .filter(pipeline -> pipeline.signal() == signal)
                .<SignalConsumer<?>>map(pipeline -> heads.get(pipeline.id()))
                .toList());
    }

    private <T, X extends Component & SignalConsumer<T>> SignalConsumer<T> register(
            ComponentHandle handle, X component, SignalDescriptor<T> signal) {
        created.add(new ComponentRef(handle.key(), component));
        return SignalConsumer.guarded(component, new Provenance(handle.id(), handle.kind(), signal));
    }

    private CreateContext context(ComponentHandle handle) {
        return new CreateContext(
                handle.id(), base, shared.computeIfAbsent(handle.kind(), _ -> new SharedComponents()));
    }

    /// Delivers to every distinct consumer. Nested fan-outs are flattened, so that a consumer reached through
    /// two pipelines without processors receives a payload once.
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
        return new FanOutConsumer<>(peers.stream().map(GraphAssembler::<T>typed).toList());
    }

    /// Restores the payload type of a consumer held by signal. [GraphValidator] has matched every producer
    /// to consumers of its own signal.
    @SuppressWarnings("unchecked")
    private static <T> SignalConsumer<T> typed(SignalConsumer<?> consumer) {
        return (SignalConsumer<T>) consumer;
    }
}
