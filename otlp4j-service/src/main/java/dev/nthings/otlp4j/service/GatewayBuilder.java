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

/// The fluent builder [Gateway#builder] returns, and the one way to describe a gateway. It registers
/// components by id, wires pipelines from the handles those registrations return, and builds an
/// unstarted [GatewayRuntime].
///
/// Each registration returns a typed handle: `input(...)` an [InputHandle], `receiver(...)` a
/// [ReceiverHandle], `processor(...)` a [ProcessorHandle], `exporter(...)` an [ExporterHandle], and
/// `connector(...)` a [ConnectorHandle]. A pipeline block accepts only those handles, so a pipeline
/// cannot name an unregistered component or use one in the wrong position. Ids are unique within a
/// component kind. What the types cannot express (an unsupported signal, an unused component, a
/// connector cycle) is reported by [#build()] as a
/// [dev.nthings.otlp4j.service.validation.GraphValidationException] before any component is created.
///
/// A builder can be built more than once; each build creates its own components.
public final class GatewayBuilder {

    // Identifies this builder's inputs to the runtimes it builds without keeping the builder reachable.
    private final Object inputOwner = new Object();
    private final Map<ComponentKey, ComponentHandle> components = new LinkedHashMap<>();
    private final Map<PipelineId, PipelineSpec> pipelines = new LinkedHashMap<>();

    private ServiceOptions service = ServiceOptions.defaults();

    GatewayBuilder() {}

    /// Registers a typed application input without opening a network listener.
    ///
    /// @param id     the component id
    /// @param signal the signal the input accepts
    /// @param <T>    the signal's domain batch type
    /// @return a handle to the registered input
    public <T> InputHandle<T> input(ComponentId id, SignalDescriptor<T> signal) {
        return register(new InputHandle<>(id, this, Objects.requireNonNull(signal, "signal")));
    }

    /// Registers a receiver under `id`, created from `config`.
    ///
    /// @param id      the component id
    /// @param factory the receiver factory
    /// @param config  the receiver config
    /// @param <C>     the config type
    /// @return a handle to the registered receiver
    public <C extends ComponentConfig> ReceiverHandle receiver(
            ComponentId id, ReceiverFactory<C> factory, C config) {
        return register(new ReceiverHandle(id, this, factory, config));
    }

    /// Registers a receiver under `id`, created from the factory's default config.
    ///
    /// @param id      the component id
    /// @param factory the receiver factory
    /// @param <C>     the config type
    /// @return a handle to the registered receiver
    public <C extends ComponentConfig> ReceiverHandle receiver(ComponentId id, ReceiverFactory<C> factory) {
        return receiver(id, factory, factory.defaultConfig());
    }

    /// Registers a processor under `id`, created from `config`.
    ///
    /// @param id      the component id
    /// @param factory the processor factory
    /// @param config  the processor config
    /// @param <C>     the config type
    /// @return a handle to the registered processor
    public <C extends ComponentConfig> ProcessorHandle processor(
            ComponentId id, ProcessorFactory<C> factory, C config) {
        return register(new ProcessorHandle(id, this, factory, config));
    }

    /// Registers a processor under `id`, created from the factory's default config.
    ///
    /// @param id      the component id
    /// @param factory the processor factory
    /// @param <C>     the config type
    /// @return a handle to the registered processor
    public <C extends ComponentConfig> ProcessorHandle processor(ComponentId id, ProcessorFactory<C> factory) {
        return processor(id, factory, factory.defaultConfig());
    }

    /// Registers an exporter under `id`, created from `config`.
    ///
    /// @param id      the component id
    /// @param factory the exporter factory
    /// @param config  the exporter config
    /// @param <C>     the config type
    /// @return a handle to the registered exporter
    public <C extends ComponentConfig> ExporterHandle exporter(
            ComponentId id, ExporterFactory<C> factory, C config) {
        return register(new ExporterHandle(id, this, factory, config));
    }

    /// Registers an exporter under `id`, created from the factory's default config.
    ///
    /// @param id      the component id
    /// @param factory the exporter factory
    /// @param <C>     the config type
    /// @return a handle to the registered exporter
    public <C extends ComponentConfig> ExporterHandle exporter(ComponentId id, ExporterFactory<C> factory) {
        return exporter(id, factory, factory.defaultConfig());
    }

    /// Registers a connector under `id`, created from `config`.
    ///
    /// @param id      the component id
    /// @param factory the connector factory
    /// @param config  the connector config
    /// @param <C>     the config type
    /// @return a handle to the registered connector
    public <C extends ComponentConfig> ConnectorHandle connector(
            ComponentId id, ConnectorFactory<C> factory, C config) {
        return register(new ConnectorHandle(id, this, factory, config));
    }

    /// Registers a connector under `id`, created from the factory's default config.
    ///
    /// @param id      the component id
    /// @param factory the connector factory
    /// @param <C>     the config type
    /// @return a handle to the registered connector
    public <C extends ComponentConfig> ConnectorHandle connector(ComponentId id, ConnectorFactory<C> factory) {
        return connector(id, factory, factory.defaultConfig());
    }

    /// Adds the pipeline `id` from a typed handle block, `p -> p.from(in).via(enrich).to(out)`.
    ///
    /// @param id   the pipeline id
    /// @param spec the pipeline wiring block
    /// @return this builder
    public GatewayBuilder pipeline(PipelineId id, Consumer<PipelineBuilder> spec) {
        Objects.requireNonNull(id, "id");
        var builder = new PipelineBuilder(this);
        spec.accept(builder);
        if (pipelines.putIfAbsent(id, builder.toSpec(id)) != null) {
            throw new IllegalArgumentException("duplicate registration: " + id);
        }
        return this;
    }

    /// Sets the service options bracketing the lifecycle.
    ///
    /// @param options the service options
    /// @return this builder
    public GatewayBuilder service(ServiceOptions options) {
        Objects.requireNonNull(options, "options");
        this.service = options;
        return this;
    }

    /// Validates and materializes the gateway with a default component context, returning an unstarted
    /// runtime.
    ///
    /// @return the unstarted runtime
    public GatewayRuntime build() {
        return build(ComponentContext.defaults());
    }

    /// Validates and materializes the gateway with the given base component context, returning an
    /// unstarted runtime.
    ///
    /// @param base the base component context every component is created with
    /// @return the unstarted runtime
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
