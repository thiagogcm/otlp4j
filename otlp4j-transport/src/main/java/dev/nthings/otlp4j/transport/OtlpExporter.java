package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import dev.nthings.otlp4j.transport.internal.client.OtlpClient;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;

/// Sends telemetry to one OTLP endpoint, for an application that owns the exporter. In a gateway, use
/// [OtlpExporterFactory].
///
/// An export is never queued here. It completes with the result of sending the payload under the configured
/// retry policy and timeout, and the caller decides what to do about a failure. The queue and redelivery of
/// the [OtlpExporterConfig] apply only in a gateway.
public final class OtlpExporter implements AutoCloseable {

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final Duration timeout;
    private final OtlpClient client;

    OtlpExporter(OtlpExporterConfig config, ComponentId id, ComponentContext context) {
        this.timeout = config.timeout().total();
        this.client = new OtlpClient(id, config, context);
    }

    /// An exporter builder, for OTLP/gRPC on localhost port 4317 unless configured otherwise. Building an
    /// exporter opens no connection.
    public static Builder builder() {
        return new Builder();
    }

    /// Makes the exporter ready to export. Calls after the first successful start change nothing.
    ///
    /// @throws IllegalArgumentException when the TLS material is incomplete or invalid
    public OtlpExporter start() {
        client.start();
        return this;
    }

    /// Whether the exporter has started and can take exports.
    public boolean isStarted() {
        return client.isStarted();
    }

    public <T> CompletionStage<DeliveryResult> export(SignalDescriptor<T> signal, T batch) {
        return export(ConsumeContext.defaults(), Payload.of(signal, batch));
    }

    public CompletionStage<DeliveryResult> export(Payload<?> payload) {
        return export(ConsumeContext.defaults(), payload);
    }

    /// Exports `payload` within the deadline of `context`, or the configured total timeout when that is
    /// shorter. A failure is a rejection that says whether sending the payload again can help. The stage
    /// itself fails when the exporter was never started and when `context` was cancelled or had expired.
    public CompletionStage<DeliveryResult> export(ConsumeContext context, Payload<?> payload) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(payload, "payload");
        var remaining = context.deadline().remaining(Clock.systemUTC());
        if (context.isCancelled() || !remaining.isPositive()) {
            return CompletableFuture.failedFuture(
                    new CancellationException("the export context was cancelled or its deadline has passed"));
        }
        var budget = TimeBudget.of(remaining.compareTo(timeout) < 0 ? remaining : timeout);
        return client.export(context, payload, budget);
    }

    /// Waits for the exports in flight. Each has reported its own outcome.
    ///
    /// @throws TimeoutException when they outlast `timeout`; they go on
    public void flush(Duration timeout) throws InterruptedException, TimeoutException {
        flush(TimeBudget.of(timeout));
    }

    void flush(TimeBudget budget) throws InterruptedException, TimeoutException {
        client.flush(budget);
    }

    /// Refuses further exports, waits for the ones in flight, and closes the connections.
    ///
    /// @throws TimeoutException when exports outlast `timeout`; they end with a retryable result
    public void shutdown(Duration timeout) throws InterruptedException, TimeoutException {
        shutdown(TimeBudget.of(timeout));
    }

    void shutdown(TimeBudget budget) throws InterruptedException, TimeoutException {
        client.shutdown(budget);
    }

    /// Shuts down within ten seconds.
    @Override
    public void close() {
        Closing.within(CLOSE_TIMEOUT, this::shutdown);
    }

    /// Builds an [OtlpExporter].
    public static final class Builder {

        private OtlpExporterConfig config = OtlpExporterConfig.defaults();
        private ComponentId id = ComponentId.parse("otlp");
        private GatewayMetrics metrics = GatewayMetrics.noop();
        private GatewayTracing tracing = GatewayTracing.noop();

        private Builder() {}

        /// The transport settings; [OtlpExporterConfig#defaults()] when not set.
        public Builder config(OtlpExporterConfig config) {
            this.config = Objects.requireNonNull(config, "config");
            return this;
        }

        /// Where the exporter reports its metrics; nowhere when not set.
        public Builder metrics(GatewayMetrics metrics) {
            this.metrics = Objects.requireNonNull(metrics, "metrics");
            return this;
        }

        /// Where the exporter records a span for each export; nowhere when not set.
        public Builder tracing(GatewayTracing tracing) {
            this.tracing = Objects.requireNonNull(tracing, "tracing");
            return this;
        }

        /// The id the exporter's results, metrics and spans are attributed to; `otlp` when not set.
        public Builder componentId(ComponentId id) {
            this.id = Objects.requireNonNull(id, "id");
            return this;
        }

        public OtlpExporter build() {
            return new OtlpExporter(config, id, new ComponentContext(metrics, tracing, Clock.systemUTC()));
        }
    }
}
