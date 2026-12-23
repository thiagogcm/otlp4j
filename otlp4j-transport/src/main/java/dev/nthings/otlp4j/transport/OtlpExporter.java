package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.delivery.QueuedExporter;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.internal.client.ExporterMetrics;
import dev.nthings.otlp4j.transport.internal.client.OtlpClient;
import dev.nthings.otlp4j.transport.internal.queue.EncodingExporter;
import dev.nthings.otlp4j.transport.internal.queue.QueueEvents;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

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
    private final OtlpClient client;
    // One wire owner can be represented by several per-signal graph facets. The owner is released
    // only after the last facet has been shut down, so reverse graph traversal cannot stop a shared
    // client while another signal still has buffered data downstream.
    private final AtomicInteger facetReferences = new AtomicInteger();

    OtlpExporter(OtlpExporterConfig config, ComponentId id, GatewayMetrics telemetry) {
        this.config = config;
        this.id = id;
        this.telemetry = telemetry;
        this.metrics = ExporterMetrics.from(telemetry, id);
        this.client = new OtlpClient(config, metrics);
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
        Payload<T> encoded;
        try {
            encoded = PayloadWire.encoded(payload);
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
        // The client's timer bounds the export by the budget and settles it as a retryable timeout, so a
        // deadline the context reports as cancellation is left to that timer: only an explicit
        // cancellation cancels the stage.
        var delivery = client.export(encoded, context.metadata(), provenance, TimeBudget.of(budget)).toCompletableFuture();
        delivery.whenComplete((result, failure) ->
                metrics.recordSend(
                        encoded, PayloadWire.size(encoded), System.nanoTime() - startedAt, result, failure));
        context.onCancel(() -> {
            if (!context.deadline().isExpired(Clock.systemUTC())) {
                delivery.cancel(true);
            }
        });
        return delivery;
    }

    /**
     * Waits for the exports in flight. Each has reported its own outcome.
     *
     * @throws TimeoutException when they outlast {@code timeout}; they go on
     */
    public void flush(Duration timeout) throws InterruptedException, TimeoutException {
        client.flush(TimeBudget.of(timeout));
    }

    /**
     * Refuses further exports, waits for the ones in flight, and closes the connections.
     *
     * @throws TimeoutException when exports outlast {@code timeout}; they end with a retryable result
     */
    public void shutdown(Duration timeout) throws InterruptedException, TimeoutException {
        client.shutdown(TimeBudget.of(timeout));
    }

    /** Shuts down within ten seconds. */
    @Override
    public void close() {
        Closing.within(DEFAULT_CLOSE_TIMEOUT, this::shutdown);
    }

    /** Creates a graph exporter facet for one signal, exporting each payload synchronously. */
    <T> Exporter<T> facet(SignalDescriptor<T> signal) {
        facetReferences.incrementAndGet();
        return new Facet<>(this, signal);
    }

    /**
     * Creates a graph exporter facet for one signal behind its own queue, so a payload is acknowledged
     * once queued, merged with others waiting there, and redelivered under the configured policy until
     * the destination takes it. The queue drives the facet, and all of an exporter's facets still share
     * one wire client.
     */
    <T> Exporter<T> queuedFacet(SignalDescriptor<T> signal) {
        var queue = queuePolicy(config);
        var provenance = new Provenance(id, ComponentKind.EXPORTER, signal);
        var events = new QueueEvents(id, signal, telemetry);
        var queued = new QueuedExporter<>(
                facet(signal), queue, config.redelivery(), OtlpPayloadSizer.exact(),
                OtlpPayloadCodec.of(signal), provenance, events);
        return new EncodingExporter<>(
                queued, id, signal, config.forwardedHeaders(), config.maxRequestBytes(), queue.batch() != null, events);
    }

    /**
     * The configured queue policy, with its batches limited to what one wire request can carry: the
     * client's largest request, and one set of forwarded header values.
     */
    private static DeliveryQueuePolicy queuePolicy(OtlpExporterConfig config) {
        var queue = Objects.requireNonNull(config.queue(), "config.queue");
        var batch = queue.batch();
        if (batch == null) {
            return queue;
        }
        var maxBytes = Math.min(batch.maxBytes(), config.maxRequestBytes());
        var partition = Stream.concat(batch.metadataKeys().stream(), config.forwardedHeaders().stream()).toList();
        return new DeliveryQueuePolicy(queue.capacityBytes(), queue.numConsumers(), queue.overflow(),
                new BatchPolicy(Math.min(batch.minBytes(), maxBytes), maxBytes, batch.flushTimeout(), partition),
                queue.persistence());
    }

    private void releaseFacet(TimeBudget budget) throws InterruptedException, TimeoutException {
        if (facetReferences.updateAndGet(count -> count > 0 ? count - 1 : 0) == 0) {
            client.shutdown(budget);
        }
    }

    /**
     * Builds an owned exporter from its {@link OtlpExporterConfig}, the one place its transport settings
     * live, plus the identity and registry its instruments report under.
     */
    public static final class Builder {

        private OtlpExporterConfig config = OtlpExporterConfig.defaults();
        private ComponentId id = ComponentId.parse("otlp");
        private GatewayMetrics gatewayMetrics = GatewayMetrics.noop();

        private Builder() {}

        /** The transport settings; {@link OtlpExporterConfig#defaults()} when not set. */
        public Builder config(OtlpExporterConfig config) {
            this.config = Objects.requireNonNull(config, "config");
            return this;
        }

        /** The registry the exporter's instruments report to; none when not set. */
        public Builder telemetry(GatewayMetrics telemetry) {
            gatewayMetrics = Objects.requireNonNull(telemetry, "telemetry");
            return this;
        }

        /** The id the exporter's results and instruments are attributed to; {@code otlp} when not set. */
        public Builder componentId(ComponentId id) {
            this.id = Objects.requireNonNull(id, "id");
            return this;
        }

        public OtlpExporter build() {
            return new OtlpExporter(config, id, gatewayMetrics);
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
        public void start() {
            owner.start();
        }

        @Override
        public FlushReport flush(TimeBudget budget) throws InterruptedException, TimeoutException {
            owner.client.flush(budget);
            return FlushReport.empty();
        }

        @Override
        public void shutdown(TimeBudget budget) throws InterruptedException, TimeoutException {
            if (released.compareAndSet(false, true)) {
                owner.releaseFacet(budget);
            }
        }

        @Override
        public String toString() {
            return "OtlpExporter(" + signal.signalName() + ")";
        }
    }
}
