package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.BatchHandler;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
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
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/// A pipeline inside an application, which submits telemetry of one signal to it. It is a [Gateway] with one input.
///
/// ```java
/// try (var pipeline = Pipeline.traces().map(this::mask).to(OtlpExporter.grpc(url)).start()) {
///     pipeline.submit(batch);
/// }
/// ```
public final class Pipeline<T extends SignalData> implements TelemetryInput<T>, AutoCloseable {

    private final Gateway gateway;
    private final TelemetryInput<T> input;

    private Pipeline(Gateway gateway, InputHandle<T> handle) {
        this.gateway = gateway;
        this.input = gateway.input(handle);
    }

    /// Describes a pipeline of traces.
    public static Builder<TracesData> traces() {
        return of(Signal.TRACES);
    }

    /// Describes a pipeline of metrics.
    public static Builder<MetricsData> metrics() {
        return of(Signal.METRICS);
    }

    /// Describes a pipeline of logs.
    public static Builder<LogsData> logs() {
        return of(Signal.LOGS);
    }

    /// Describes a pipeline of profiles.
    public static Builder<ProfilesData> profiles() {
        return of(Signal.PROFILES);
    }

    /// Describes a pipeline, for code that works on any signal.
    public static <T extends SignalData> Builder<T> of(Signal<T> signal) {
        return new Builder<>(signal);
    }

    /// Starts the pipeline, as [Gateway#start] does.
    ///
    /// @return this pipeline, for a `try` with resources
    public Pipeline<T> start() {
        gateway.start();
        return this;
    }

    @Override
    public Signal<T> signal() {
        return input.signal();
    }

    @Override
    public DeliveryResult submit(T batch, ConsumeContext context) throws InterruptedException {
        return input.submit(batch, context);
    }

    @Override
    public FlushReport flush(Duration timeout) {
        return gateway.flush(timeout);
    }

    /// Stops the pipeline, as [Gateway#shutdown] does.
    ///
    /// @param timeout how long to wait
    public void shutdown(Duration timeout) {
        gateway.shutdown(timeout);
    }

    /// Stops the pipeline within [Builder#shutdownTimeout].
    @Override
    public void close() {
        gateway.close();
    }

    /// Describes a [Pipeline]. It can build several, each with components of its own.
    ///
    /// The stages, targets and settings are those of a [PipelineBuilder] and a [GatewayBuilder].
    public static final class Builder<T extends SignalData> {

        private final GatewayBuilder gateway = Gateway.builder();
        private final InputHandle<T> input;
        private final PipelineBuilder<T> pipeline;

        private Builder(Signal<T> signal) {
            input = gateway.input(signal);
            pipeline = gateway.pipeline(signal).from(input);
        }

        /// Lets through the batches `predicate` accepts. The others are accepted from their sender and dropped.
        public Builder<T> filter(Predicate<? super T> predicate) {
            pipeline.filter(predicate);
            return this;
        }

        /// Replaces each batch with what `transform` returns for it, which must not be null.
        public Builder<T> map(UnaryOperator<T> transform) {
            pipeline.map(transform);
            return this;
        }

        /// Adds a processor.
        public Builder<T> via(ProcessorFactory<? super T> factory) {
            pipeline.via(factory);
            return this;
        }

        /// Adds a processor under a name of its own, which its metrics and logs carry.
        public Builder<T> via(String name, ProcessorFactory<? super T> factory) {
            pipeline.via(name, factory);
            return this;
        }

        /// Ends the pipeline in an exporter, besides those it already has.
        public Builder<T> to(ExporterFactory factory) {
            pipeline.to(factory);
            return this;
        }

        /// Ends the pipeline in an exporter under a name, which a second one of a type needs.
        public Builder<T> to(String name, ExporterFactory factory) {
            pipeline.to(name, factory);
            return this;
        }

        /// Ends the pipeline in a function. A batch is accepted when the function returns, and rejected retryably when
        /// it throws.
        ///
        /// @param type names the function in metrics and logs
        public Builder<T> to(String type, BatchHandler<? super T> handler) {
            pipeline.to(type, handler);
            return this;
        }

        /// Where the pipeline reports its own metrics. The default reports none.
        public Builder<T> reportMetrics(GatewayMetrics metrics) {
            gateway.reportMetrics(metrics);
            return this;
        }

        /// Where the pipeline records a span for the work on each request. The default records none.
        public Builder<T> reportSpans(GatewayTracing tracing) {
            gateway.reportSpans(tracing);
            return this;
        }

        /// The clock its components use. The default is the system clock.
        public Builder<T> clock(Clock clock) {
            gateway.clock(clock);
            return this;
        }

        /// How long all components together may take to start. The default is 30 seconds.
        public Builder<T> startTimeout(Duration timeout) {
            gateway.startTimeout(timeout);
            return this;
        }

        /// How long [Pipeline#close] waits for all components to deliver what they hold and stop. The default is 30
        /// seconds.
        public Builder<T> shutdownTimeout(Duration timeout) {
            gateway.shutdownTimeout(timeout);
            return this;
        }

        /// Creates a pipeline that has not started.
        ///
        /// @throws dev.nthings.otlp4j.service.validation.GraphValidationException when it has no exporter, or one that
        ///                                                                        does not support its signal
        public Pipeline<T> build() {
            return new Pipeline<>(gateway.build(), input);
        }

        /// Creates a pipeline and starts it.
        public Pipeline<T> start() {
            return build().start();
        }
    }
}
