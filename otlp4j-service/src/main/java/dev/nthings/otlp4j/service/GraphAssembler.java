package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.Component;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.service.internal.ApplicationInput;
import dev.nthings.otlp4j.service.internal.FanOutConsumer;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/// Creates the components of a validated [Topology], each after everything downstream of it, because a component is
/// handed the consumer it feeds.
///
/// Every consumer is made a [Downstream], so a component that fails answers with a rejection instead of an exception.
final class GraphAssembler {

    private record ExporterFacet(ExporterHandle exporter, Signal<?> signal) {}

    private final Topology topology;
    private final GatewayMetrics metrics;
    private final GatewayTracing tracing;
    private final Clock clock;
    private final List<ComponentRef> created = new ArrayList<>();
    private final Map<PipelineId, Downstream<?>> heads = new HashMap<>();
    private final Map<ExporterHandle, ComponentContext> exporterContexts = new HashMap<>();
    private final Map<ExporterFacet, Downstream<?>> exporters = new HashMap<>();
    private final Map<ConnectorHandle<?, ?>, Downstream<?>> connectors = new HashMap<>();

    GraphAssembler(Topology topology, GatewayMetrics metrics, GatewayTracing tracing, Clock clock) {
        this.topology = topology;
        this.metrics = metrics;
        this.tracing = tracing;
        this.clock = clock;
    }

    /// The components created so far, also after [#assemble()] has failed.
    List<ComponentRef> created() {
        return created;
    }

    void assemble() {
        topology.downstreamFirst().forEach(pipeline -> pipeline(pipeline, pipeline.signal()));
        for (var component : topology.components()) {
            switch (component) {
                case ReceiverHandle receiver -> receiver(receiver);
                case InputHandle<?> input -> input(input);
                case ExporterHandle _, ConnectorHandle<?, ?> _ -> { }
            }
        }
    }

    private <T extends SignalData> void pipeline(PipelineSpec pipeline, Signal<T> signal) {
        Downstream<T> next = fanOut(pipeline.sinks().stream().<Downstream<?>>map(sink -> switch (sink) {
            case ExporterHandle exporter -> exporter(exporter, signal);
            case ConnectorHandle<?, ?> connector -> connector(connector);
        }).toList());
        for (var stage : pipeline.stages().reversed()) {
            next = register(stage.key(), processor(stage, signal, next));
        }
        heads.put(pipeline.id(), next);
    }

    /// Creates the processor of one stage, whose factory takes the batches of the pipeline: [PipelineBuilder#via] makes
    /// sure of it.
    @SuppressWarnings("unchecked")
    private <T extends SignalData> Processor<T> processor(Stage stage, Signal<T> signal, Downstream<T> next) {
        return ((ProcessorFactory<T>) stage.factory()).create(context(stage.id()), signal, next);
    }

    private void receiver(ReceiverHandle receiver) {
        var consumers = SignalConsumers.none();
        for (var pipeline : topology.fedBy(receiver)) {
            consumers = route(receiver, pipeline.signal(), consumers);
        }
        created.add(new ComponentRef(
                receiver.key(), receiver.factory().create(context(receiver.id()), consumers)));
    }

    private <T extends SignalData> SignalConsumers route(
            ReceiverHandle receiver, Signal<T> signal, SignalConsumers consumers) {
        return consumers.signals().contains(signal) ? consumers : consumers.with(signal, headsFedBy(receiver, signal));
    }

    private <T extends SignalData> void input(InputHandle<T> input) {
        created.add(new ComponentRef(
                input.key(), new ApplicationInput<>(headsFedBy(input, input.signal()), clock)));
    }

    /// One exporter per handle and signal, shared by every pipeline of that signal that ends in it.
    private Downstream<?> exporter(ExporterHandle handle, Signal<?> signal) {
        return exporters.computeIfAbsent(new ExporterFacet(handle, signal), _ -> register(handle.key(),
                handle.factory().create(
                        exporterContexts.computeIfAbsent(handle, exporter -> context(exporter.id())), signal)));
    }

    /// One connector per handle.
    private Downstream<?> connector(ConnectorHandle<?, ?> handle) {
        return connectors.computeIfAbsent(handle, _ -> createConnector(handle));
    }

    private <I extends SignalData, O extends SignalData> Downstream<I> createConnector(ConnectorHandle<I, O> handle) {
        var factory = handle.factory();
        return register(handle.key(), factory.create(context(handle.id()), headsFedBy(handle, factory.to())));
    }

    private <T extends SignalData> Downstream<T> headsFedBy(PipelineSource<?> source, Signal<T> signal) {
        return fanOut(topology.fedBy(source).stream()
                .filter(pipeline -> pipeline.signal() == signal)
                .<Downstream<?>>map(pipeline -> heads.get(pipeline.id()))
                .toList());
    }

    private <T extends SignalData, X extends Component & SignalConsumer<T>> Downstream<T> register(
            ComponentKey key, X component) {
        created.add(new ComponentRef(key, component));
        return Downstream.of(component, key.id().toString());
    }

    private ComponentContext context(ComponentId id) {
        return ComponentContext.of(id).withMetrics(metrics).withTracing(tracing).withClock(clock);
    }

    /// Delivers to every distinct consumer. Nested fan-outs are flattened, so that a consumer reached through two
    /// pipelines without processors receives a payload once.
    ///
    /// @param consumers consumers of the signal of `T`, which the types of the handles and [GraphValidator] make sure of
    @SuppressWarnings("unchecked")
    private static <T extends SignalData> Downstream<T> fanOut(List<Downstream<?>> consumers) {
        List<Downstream<T>> peers = new ArrayList<>();
        for (var consumer : consumers) {
            var reached = consumer instanceof FanOutConsumer<?> nested
                    ? ((FanOutConsumer<T>) nested).peers()
                    : List.of((Downstream<T>) consumer);
            for (var peer : reached) {
                // By identity, because components that are equal can still be two.
                if (peers.stream().noneMatch(known -> known == peer)) {
                    peers.add(peer);
                }
            }
        }
        return peers.size() == 1 ? peers.getFirst() : new FanOutConsumer<>(peers);
    }
}
