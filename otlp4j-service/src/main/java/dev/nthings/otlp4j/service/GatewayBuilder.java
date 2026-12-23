package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ConnectorFactory;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/// Describes a gateway: registers components, wires them into pipelines, and builds an unstarted
/// [GatewayRuntime].
///
/// Every registration returns a handle, and pipelines are wired from handles, so the compiler rejects a component
/// in a place it cannot take. [#build()] reports what the types cannot express, such as an unsupported signal, a
/// component nothing uses, or a cycle.
///
/// Ids are unique among the components of a kind. Each build creates components of its own.
public final class GatewayBuilder {

    // Identifies this builder's inputs to the runtimes it builds without keeping the builder reachable.
    private final Object inputOwner = new Object();
    private final Map<ComponentKey, ComponentHandle> components = new LinkedHashMap<>();
    private final Map<PipelineId, PipelineSpec> pipelines = new LinkedHashMap<>();

    private ServiceOptions service = ServiceOptions.defaults();

    GatewayBuilder() {}

    /// Registers an input the application submits telemetry through.
    public <T> InputHandle<T> input(ComponentId id, SignalDescriptor<T> signal) {
        return register(new InputHandle<>(id, this, Objects.requireNonNull(signal, "signal")));
    }

    /// Registers a receiver.
    public <C extends ComponentConfig> ReceiverHandle receiver(
            ComponentId id, ReceiverFactory<C> factory, C config) {
        return register(new ReceiverHandle(id, this, factory, config));
    }

    /// Registers a receiver with the default configuration of its factory.
    public <C extends ComponentConfig> ReceiverHandle receiver(ComponentId id, ReceiverFactory<C> factory) {
        return receiver(id, factory, factory.defaultConfig());
    }

    /// Registers a processor.
    public <C extends ComponentConfig> ProcessorHandle processor(
            ComponentId id, ProcessorFactory<C> factory, C config) {
        return register(new ProcessorHandle(id, this, factory, config));
    }

    /// Registers a processor with the default configuration of its factory.
    public <C extends ComponentConfig> ProcessorHandle processor(ComponentId id, ProcessorFactory<C> factory) {
        return processor(id, factory, factory.defaultConfig());
    }

    /// Registers an exporter.
    public <C extends ComponentConfig> ExporterHandle exporter(
            ComponentId id, ExporterFactory<C> factory, C config) {
        return register(new ExporterHandle(id, this, factory, config));
    }

    /// Registers an exporter with the default configuration of its factory.
    public <C extends ComponentConfig> ExporterHandle exporter(ComponentId id, ExporterFactory<C> factory) {
        return exporter(id, factory, factory.defaultConfig());
    }

    /// Registers a connector.
    public <C extends ComponentConfig> ConnectorHandle connector(
            ComponentId id, ConnectorFactory<C> factory, C config) {
        return register(new ConnectorHandle(id, this, factory, config));
    }

    /// Registers a connector with the default configuration of its factory.
    public <C extends ComponentConfig> ConnectorHandle connector(ComponentId id, ConnectorFactory<C> factory) {
        return connector(id, factory, factory.defaultConfig());
    }

    /// Adds a pipeline, wired as in `p -> p.from(in).via(enrich).to(out)`.
    public GatewayBuilder pipeline(PipelineId id, Consumer<PipelineBuilder> spec) {
        Objects.requireNonNull(id, "id");
        var builder = new PipelineBuilder(this);
        spec.accept(builder);
        if (pipelines.putIfAbsent(id, builder.toSpec(id)) != null) {
            throw new IllegalArgumentException("duplicate registration: " + id);
        }
        return this;
    }

    /// Sets how long the gateway may take to start and to shut down.
    public GatewayBuilder service(ServiceOptions options) {
        Objects.requireNonNull(options, "options");
        this.service = options;
        return this;
    }

    /// Creates the components, without metrics and on the system clock.
    ///
    /// @throws dev.nthings.otlp4j.service.validation.GraphValidationException when the wiring cannot work
    public GatewayRuntime build() {
        return build(ComponentContext.defaults());
    }

    /// Creates the components.
    ///
    /// @param base the metrics and clock they use
    /// @throws dev.nthings.otlp4j.service.validation.GraphValidationException when the wiring cannot work
    public GatewayRuntime build(ComponentContext base) {
        Objects.requireNonNull(base, "base");
        var topology = new Topology(List.copyOf(components.values()), List.copyOf(pipelines.values()));
        GraphValidator.validate(topology);
        var dot = GraphvizRenderer.render(topology.pipelines());
        var assembler = new GraphAssembler(topology, base);
        try {
            assembler.assemble();
        } catch (Error | RuntimeException failure) {
            // The factories that did return may have acquired resources.
            try {
                new GatewayRuntime(dot, service, assembler.created()).close();
            } catch (Error | RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        return new GatewayRuntime(dot, service, assembler.created());
    }

    Object inputOwner() {
        return inputOwner;
    }

    private <H extends ComponentHandle> H register(H handle) {
        if (components.putIfAbsent(handle.key(), handle) != null) {
            throw new IllegalArgumentException("duplicate registration: " + handle.id());
        }
        return handle;
    }
}
