package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentFactory;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ConnectorFactory;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Clock;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/// Describes a [Gateway]: its components, the pipelines between them, and what the gateway reports about itself.
///
/// ```java
/// var gateway = Gateway.builder();
/// var in = gateway.receiver(OtlpReceiver.grpc());
/// var out = gateway.exporter(OtlpExporter.grpc("http://collector:4317"));
/// gateway.traces().from(in).filter(batch -> !batch.isEmpty()).to(out);
/// gateway.logs().from(in).to(out);
///
/// try (var running = gateway.start()) {
///     // ...
/// }
/// ```
///
/// Registering a component returns a handle, and pipelines are wired from handles, so the compiler rejects a component
/// in a place it cannot take or on a signal it does not carry. [#build] reports what the types cannot express.
///
/// A component goes by its type, such as `otlp`. A second one of the same type needs a name, and goes by both, as in
/// `otlp/archive`. A receiver and an exporter may share an id.
///
/// A builder can build several gateways. Each has components of its own.
public final class GatewayBuilder {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    private final Map<ComponentKey, ComponentHandle> components = new LinkedHashMap<>();
    private final Set<ComponentKey> claimed = new HashSet<>();
    private final Map<PipelineId, PipelineBuilder<?>> pipelines = new LinkedHashMap<>();

    private GatewayMetrics metrics = GatewayMetrics.noop();
    private GatewayTracing tracing = GatewayTracing.noop();
    private Clock clock = Clock.systemUTC();
    private Duration startTimeout = DEFAULT_TIMEOUT;
    private Duration shutdownTimeout = DEFAULT_TIMEOUT;

    GatewayBuilder() {}

    /// Registers a receiver.
    public ReceiverHandle receiver(ReceiverFactory factory) {
        return receiver("", factory);
    }

    /// Registers a receiver under a name.
    public ReceiverHandle receiver(String name, ReceiverFactory factory) {
        return register(new ReceiverHandle(id(factory, name), this, factory));
    }

    /// Registers an input the application submits telemetry of `signal` through, named after the signal.
    public <T extends SignalData> InputHandle<T> input(Signal<T> signal) {
        return input(signal.name(), signal);
    }

    /// Registers an input the application submits telemetry of `signal` through.
    public <T extends SignalData> InputHandle<T> input(String name, Signal<T> signal) {
        Objects.requireNonNull(signal, "signal");
        return register(new InputHandle<>(new ComponentId("input", name), this, signal));
    }

    /// Registers an exporter. Pipelines of several signals can end in it.
    public ExporterHandle exporter(ExporterFactory factory) {
        return exporter("", factory);
    }

    /// Registers an exporter under a name.
    public ExporterHandle exporter(String name, ExporterFactory factory) {
        return register(new ExporterHandle(id(factory, name), this, factory));
    }

    /// Registers a connector, to end pipelines of one signal and feed those of another.
    public <I extends SignalData, O extends SignalData> ConnectorHandle<I, O> connector(
            ConnectorFactory<I, O> factory) {
        return connector("", factory);
    }

    /// Registers a connector under a name.
    public <I extends SignalData, O extends SignalData> ConnectorHandle<I, O> connector(
            String name, ConnectorFactory<I, O> factory) {
        return register(new ConnectorHandle<>(id(factory, name), this, factory));
    }

    /// Adds the pipeline `traces`.
    public PipelineBuilder<TracesData> traces() {
        return pipeline(Signal.TRACES);
    }

    /// Adds the pipeline `traces/<name>`.
    public PipelineBuilder<TracesData> traces(String name) {
        return pipeline(name, Signal.TRACES);
    }

    /// Adds the pipeline `metrics`.
    public PipelineBuilder<MetricsData> metrics() {
        return pipeline(Signal.METRICS);
    }

    /// Adds the pipeline `metrics/<name>`.
    public PipelineBuilder<MetricsData> metrics(String name) {
        return pipeline(name, Signal.METRICS);
    }

    /// Adds the pipeline `logs`.
    public PipelineBuilder<LogsData> logs() {
        return pipeline(Signal.LOGS);
    }

    /// Adds the pipeline `logs/<name>`.
    public PipelineBuilder<LogsData> logs(String name) {
        return pipeline(name, Signal.LOGS);
    }

    /// Adds the pipeline `profiles`.
    public PipelineBuilder<ProfilesData> profiles() {
        return pipeline(Signal.PROFILES);
    }

    /// Adds the pipeline `profiles/<name>`.
    public PipelineBuilder<ProfilesData> profiles(String name) {
        return pipeline(name, Signal.PROFILES);
    }

    /// Adds the unnamed pipeline of a signal, for code that works on any of them.
    public <T extends SignalData> PipelineBuilder<T> pipeline(Signal<T> signal) {
        return pipeline("", signal);
    }

    /// Adds a pipeline, for code that works on any signal.
    public <T extends SignalData> PipelineBuilder<T> pipeline(String name, Signal<T> signal) {
        var id = new PipelineId(signal, name);
        var pipeline = new PipelineBuilder<T>(this, id);
        if (pipelines.putIfAbsent(id, pipeline) != null) {
            throw new IllegalArgumentException("there already is a pipeline " + id + "; give this one another name");
        }
        return pipeline;
    }

    /// Where the gateway reports its own metrics. The default reports none.
    public GatewayBuilder reportMetrics(GatewayMetrics metrics) {
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        return this;
    }

    /// Where the gateway records a span for the work on each request. The default records none.
    public GatewayBuilder reportSpans(GatewayTracing tracing) {
        this.tracing = Objects.requireNonNull(tracing, "tracing");
        return this;
    }

    /// The clock its components use. The default is the system clock.
    public GatewayBuilder clock(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
        return this;
    }

    /// How long all components together may take to start. The default is 30 seconds.
    public GatewayBuilder startTimeout(Duration timeout) {
        startTimeout = positive(timeout);
        return this;
    }

    /// How long [Gateway#close] waits for all components to deliver what they hold and stop. The default is 30 seconds.
    public GatewayBuilder shutdownTimeout(Duration timeout) {
        shutdownTimeout = positive(timeout);
        return this;
    }

    /// Creates a gateway that has not started.
    ///
    /// @throws dev.nthings.otlp4j.service.validation.GraphValidationException when the wiring cannot work
    public Gateway build() {
        var topology = new Topology(
                List.copyOf(components.values()), pipelines.values().stream().map(PipelineBuilder::toSpec).toList());
        GraphValidator.validate(topology);
        var graph = GraphvizRenderer.render(topology.pipelines());
        var assembler = new GraphAssembler(topology, metrics, tracing, clock);
        try {
            assembler.assemble();
        } catch (Error | RuntimeException failure) {
            // The factories that did return may have acquired resources.
            try {
                new Gateway(this, graph, startTimeout, shutdownTimeout, assembler.created()).close();
            } catch (Error | RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        return new Gateway(this, graph, startTimeout, shutdownTimeout, assembler.created());
    }

    /// Creates a gateway and starts it.
    ///
    /// @throws dev.nthings.otlp4j.service.validation.GraphValidationException when the wiring cannot work
    /// @throws GatewayLifecycleException when a component could not start in time
    public Gateway start() {
        return build().start();
    }

    /// Takes an id, which no other component of the kind can then have.
    void claim(ComponentKey key) {
        if (!claimed.add(key)) {
            throw new IllegalArgumentException(
                    "another component is registered as " + key + "; give this one a name of its own");
        }
    }

    private <H extends ComponentHandle> H register(H handle) {
        claim(handle.key());
        components.put(handle.key(), handle);
        return handle;
    }

    private static ComponentId id(ComponentFactory factory, String name) {
        return new ComponentId(factory.type(), name);
    }

    private static Duration positive(Duration timeout) {
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("a timeout must be positive, but was " + timeout);
        }
        return timeout;
    }
}
