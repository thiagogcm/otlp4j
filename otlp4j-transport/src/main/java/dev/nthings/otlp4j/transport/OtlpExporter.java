package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.FlushContext;
import dev.nthings.otlp4j.core.component.ShutdownContext;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.delivery.QueuedExporter;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.internal.ArmeriaOtlpClient;
import dev.nthings.otlp4j.transport.internal.ExporterMetrics;
import dev.nthings.otlp4j.transport.internal.MemoizingExporter;
import dev.nthings.otlp4j.transport.internal.QueueEvents;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * An owned in-process OTLP exporter.
 *
 * <p>{@code build()} only validates and captures configuration. The wire client acquires its network
 * resources in {@code start()}, making ownership and startup failures explicit. The configuration's
 * {@link OtlpProtocol} selects OTLP/gRPC or OTLP/HTTP. Exporting a domain batch is
 * type safe through the signal descriptor; graph factories use the signal facet.
 *
 * <p>An owned exporter is never queued: {@code export} completes with the real end-to-end result of one
 * bounded wire attempt (the configured retry and timeout), so a direct caller decides what to do with a
 * failure. The queue and redelivery of {@link OtlpExporterConfig} apply only to the facets a gateway
 * creates, which wrap this exporter in a per-signal queue.
 */
public final class OtlpExporter implements AutoCloseable {

    private static final Duration DEFAULT_CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final OtlpExporterConfig config;
    private final ComponentId id;
    private final GatewayMetrics telemetry;
    private final ExporterMetrics metrics;
    private final ArmeriaOtlpClient client;
    // One wire owner can be represented by several per-signal graph facets. The owner is released
    // only after the last facet has been shut down, so reverse graph traversal cannot stop a shared
    // client while another signal still has buffered data downstream.
    private final AtomicInteger facetReferences = new AtomicInteger();

    OtlpExporter(OtlpExporterConfig config, ComponentId id, GatewayMetrics telemetry) {
        this.config = config;
        this.id = id;
        this.telemetry = telemetry;
        this.metrics = ExporterMetrics.from(telemetry, id);
        this.client = new ArmeriaOtlpClient(config, metrics);
    }

    /** Returns an exporter builder, for OTLP/gRPC on localhost port 4317 unless configured otherwise. */
    public static Builder builder() {
        return new Builder();
    }

    /** Starts the wire client. Calls after the first successful start are idempotent. */
    public OtlpExporter start() {
        client.start();
        return this;
    }

    /** Whether the exporter has completed startup and can accept batches. */
    public boolean isStarted() {
        return client.isStarted();
    }

    /** Exports one typed domain batch using the default consume context. */
    public <T> CompletionStage<DeliveryResult> export(SignalDescriptor<T> signal, T batch) {
        return export(ConsumeContext.defaults(), Payload.of(signal, batch));
    }

    /** Exports one typed payload. */
    public <T> CompletionStage<DeliveryResult> export(Payload<T> payload) {
        return export(ConsumeContext.defaults(), payload);
    }

    /** Exports one typed domain batch under a caller-supplied delivery context. */
    public <T> CompletionStage<DeliveryResult> export(
            ConsumeContext context, SignalDescriptor<T> signal, T batch) {
        return export(context, Payload.of(signal, batch));
    }

    /** Exports one typed payload under a caller-supplied delivery context. */
    public <T> CompletionStage<DeliveryResult> export(ConsumeContext context, Payload<T> payload) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(payload, "payload");
        if (context.isCancelled()) {
            return CompletableFuture.failedFuture(new CancellationException("export context is cancelled"));
        }
        var remaining = context.deadline().remaining(Clock.systemUTC());
        if (remaining.isNegative() || remaining.isZero()) {
            return CompletableFuture.failedFuture(new CancellationException("export context deadline elapsed"));
        }
        var provenance = new Provenance(id, ComponentKind.EXPORTER, payload.signal());
        Payload<T> effectivePayload;
        long serializedBytes;
        try {
            effectivePayload = PayloadWire.memoize(payload);
            serializedBytes = serializedSize(effectivePayload);
        } catch (RuntimeException e) {
            // The payload cannot be marshalled; re-sending the same payload cannot change that.
            return CompletableFuture.completedFuture(
                    DeliveryResult.permanentFrom("failed to prepare the OTLP request", e, provenance));
        }
        var startedAt = System.nanoTime();
        remaining = context.deadline().remaining(Clock.systemUTC());
        if (context.isCancelled() || remaining.isNegative() || remaining.isZero()) {
            return CompletableFuture.failedFuture(new CancellationException("export context expired during encoding"));
        }
        var total = config.timeout().total();
        var budget = remaining.compareTo(total) < 0 ? remaining : total;
        // The client gates registration against shutdown; encoding need not serialize every caller
        // on the owner's lifecycle monitor.
        var delivery = client.export(effectivePayload, provenance).toCompletableFuture();
        delivery.whenComplete((result, failure) ->
                metrics.recordSend(effectivePayload, serializedBytes, System.nanoTime() - startedAt, result, failure));
        context.onCancel(() -> delivery.cancel(true));
        // The caller's remaining deadline may be shorter than the client's own total deadline; when it
        // elapses first the export settles as the same retryable timeout the client would report, and
        // the client cancels the wire call because it sees its stage settled early.
        return delivery.completeOnTimeout(
                ArmeriaOtlpClient.totalDeadlineExceeded(provenance), TimeUnit.NANOSECONDS.convert(budget),
                TimeUnit.NANOSECONDS);
    }

    /** Flushes in-flight exports and returns an empty report because the wire client has no buffer. */
    public CompletionStage<FlushReport> flush(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }
        return client.flush(timeout);
    }

    /** Drains in-flight exports and releases wire resources within {@code timeout}. */
    public CompletionStage<Void> shutdown(Duration timeout) {
        return client.shutdown(timeout);
    }

    @Override
    public void close() {
        shutdown(DEFAULT_CLOSE_TIMEOUT).toCompletableFuture().join();
    }

    /** Creates a graph exporter facet for one signal, exporting each payload synchronously. */
    <T> Exporter<T> facet(SignalDescriptor<T> signal) {
        facetReferences.incrementAndGet();
        return new Facet<>(this, signal);
    }

    /**
     * Creates a graph exporter facet for one signal behind its own queue, so a payload is acknowledged
     * once queued and redelivered under the configured policy until the destination takes it. The
     * queue drives the facet, and all of an exporter's facets still share one wire client. The payload
     * is memoized before it is queued so that a redelivery reuses the encoded request.
     */
    <T> Exporter<T> queuedFacet(SignalDescriptor<T> signal) {
        var queue = Objects.requireNonNull(config.queue(), "config.queue");
        var provenance = new Provenance(id, ComponentKind.EXPORTER, signal);
        var queued = new QueuedExporter<>(
                facet(signal), queue, config.redelivery(), provenance, new QueueEvents(id, signal, telemetry));
        return new MemoizingExporter<>(queued, id, signal);
    }

    private CompletionStage<Void> releaseFacet(Duration timeout) {
        var remaining = facetReferences.updateAndGet(count -> count > 0 ? count - 1 : 0);
        return remaining == 0 ? shutdown(timeout) : CompletableFuture.completedFuture(null);
    }

    private static long serializedSize(Payload<?> payload) {
        return PayloadWire.size(payload);
    }

    /** Fluent owned exporter builder. */
    public static final class Builder {

        private OtlpExporterConfig.Builder config = OtlpExporterConfig.builder();
        private ComponentId id = ComponentId.parse("otlp");
        private GatewayMetrics gatewayMetrics = GatewayMetrics.noop();

        private Builder() {}

        public Builder config(OtlpExporterConfig config) {
            this.config = Objects.requireNonNull(config, "config").toBuilder();
            return this;
        }

        public Builder fromEnvironment() {
            config.fromEnvironment();
            return this;
        }

        public Builder protocol(OtlpProtocol protocol) {
            config.protocol(protocol);
            return this;
        }

        public Builder endpoint(String url) {
            config.endpoint(url);
            return this;
        }

        public Builder endpoint(String host, int port) {
            config.endpoint(host, port);
            return this;
        }

        public Builder path(String path) {
            config.path(path);
            return this;
        }

        public Builder timeout(Duration timeout) {
            config.timeout(timeout);
            return this;
        }

        public Builder totalTimeout(Duration timeout) {
            config.totalTimeout(timeout);
            return this;
        }

        public Builder tls(Tls tls) {
            config.tls(tls);
            return this;
        }

        public Builder addHeader(String key, String value) {
            config.addHeader(key, value);
            return this;
        }

        public Builder headers(Map<String, String> headers) {
            config.headers(headers);
            return this;
        }

        public Builder headers(Supplier<Map<String, String>> supplier) {
            config.headers(supplier);
            return this;
        }

        public Builder compression(Compression compression) {
            config.compression(compression);
            return this;
        }

        public Builder compression(String compression) {
            config.compression(compression);
            return this;
        }

        public Builder retryPolicy(RetryPolicy retry) {
            config.retryPolicy(retry);
            return this;
        }

        public Builder telemetry(GatewayMetrics telemetry) {
            gatewayMetrics = Objects.requireNonNull(telemetry, "telemetry");
            return this;
        }

        public Builder componentId(ComponentId id) {
            this.id = Objects.requireNonNull(id, "id");
            return this;
        }

        public OtlpExporter build() {
            return new OtlpExporter(config.build(), id, gatewayMetrics);
        }
    }

    private static final class Facet<T> implements Exporter<T> {

        private final OtlpExporter owner;
        private final SignalDescriptor<T> signal;
        private final AtomicBoolean released = new AtomicBoolean();

        private Facet(OtlpExporter owner, SignalDescriptor<T> signal) {
            this.owner = owner;
            this.signal = signal;
        }

        @Override
        public CompletionStage<DeliveryResult> consume(
                ConsumeContext context, Payload<T> data) {
            return owner.export(context, data);
        }

        @Override
        public CompletionStage<Void> start() {
            owner.start();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<FlushReport> flush(FlushContext context) {
            return owner.flush(context.deadline());
        }

        @Override
        public CompletionStage<Void> shutdown(ShutdownContext context) {
            if (!released.compareAndSet(false, true)) {
                return CompletableFuture.completedFuture(null);
            }
            return owner.releaseFacet(context.deadline());
        }

        @Override
        public String toString() {
            return "OtlpExporter(" + signal.signalName() + ")";
        }
    }
}
