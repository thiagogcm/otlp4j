package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.time.Clock;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Delivers payloads to one endpoint, whichever protocol it speaks. It prepares each request on the
/// calling thread, has an [ExportDelivery] carry it over the configured [Wire], measures it, and drains
/// what is in flight at shutdown.
public final class OtlpClient {

    private static final Logger log = LoggerFactory.getLogger(OtlpClient.class);

    private final ComponentId id;
    private final OtlpExporterConfig config;
    private final ExporterMetrics metrics;
    private final OutageLog outages;
    private final RequestEncoder encoder;
    private final Set<ExportDelivery> inFlight = ConcurrentHashMap.newKeySet();
    private final CountDownLatch stopped = new CountDownLatch(1);
    private @Nullable Wire wire;
    private boolean closing;

    /// Builds a client; it acquires network resources only on [#start()].
    ///
    /// @param id the exporter that results and instruments are attributed to
    public OtlpClient(ComponentId id, OtlpExporterConfig config, GatewayMetrics telemetry) {
        this.id = id;
        this.config = config;
        this.metrics = new ExporterMetrics(telemetry, id);
        this.outages = new OutageLog(log, id, config, System::nanoTime);
        this.encoder = new RequestEncoder(config);
    }

    /// Creates the protocol's resources, without connecting. Idempotent until shutdown begins.
    ///
    /// @throws IllegalArgumentException when the TLS material is incomplete or invalid
    public synchronized void start() {
        if (closing) {
            throw new IllegalStateException("exporter is already stopped");
        }
        if (wire == null) {
            log.info("exporter {} sends OTLP over {} to {}:{}", id, config.protocol(), config.host(), config.port());
            wire = switch (config.protocol()) {
                case GRPC -> new GrpcWire(config);
                case HTTP -> new HttpWire(config);
            };
        }
    }

    /// Whether the client has started and shutdown has not begun.
    public synchronized boolean isStarted() {
        return wire != null && !closing;
    }

    /// Exports one payload. Every failure is a typed result, except that of an exporter that was never
    /// started, which fails the future.
    ///
    /// @param context has the client's headers, for those the config forwards, and can cancel the export
    /// @param budget  the time the export may take, retries included
    /// @return the outcome; cancelling the future abandons the export
    public CompletableFuture<DeliveryResult> export(ConsumeContext context, Payload<?> payload, TimeBudget budget) {
        var provenance = new Provenance(id, ComponentKind.EXPORTER, payload.signal());
        var startedAt = System.nanoTime();
        final Payload<?> encoded;
        try {
            encoded = ExportRequests.encoded(payload);
        } catch (RuntimeException e) {
            var result = unprepared(e, provenance);
            metrics.recordExport(payload, 0, System.nanoTime() - startedAt, result);
            return CompletableFuture.completedFuture(result);
        }
        var settled = deliver(context, encoded, provenance, budget);
        settled.whenComplete((result, _) -> {
            metrics.recordExport(encoded, ExportRequests.size(encoded), System.nanoTime() - startedAt, result);
            outages.ended(result);
        });
        return settled;
    }

    private CompletableFuture<DeliveryResult> deliver(
            ConsumeContext context, Payload<?> encoded, Provenance provenance, TimeBudget budget) {
        final ExportDelivery delivery;
        synchronized (this) {
            if (closing) {
                return CompletableFuture.completedFuture(
                        DeliveryResult.shuttingDown("exporter is stopping", provenance));
            }
            if (wire == null) {
                return CompletableFuture.failedFuture(new IllegalStateException("exporter has not been started"));
            }
            // Under the lock, so that shutdown waits for every export that was accepted.
            delivery = new ExportDelivery(
                    wire, config, () -> metrics.recordRetry(encoded.signal()), provenance, budget);
            inFlight.add(delivery);
        }
        var settled = delivery.settled();
        settled.whenComplete((_, _) -> inFlight.remove(delivery));
        try {
            // Before the request is prepared, so that one cancelled meanwhile is not sent.
            context.onCancel(() -> {
                // A context also reports its deadline this way, which the budget turns into a timeout result.
                if (!context.deadline().isExpired(Clock.systemUTC())) {
                    settled.cancel(true);
                }
            });
            delivery.start(new Wire.Request(
                    encoder.encode(ExportRequests.bytes(encoded)), ExportHeaders.resolve(config, context.metadata()),
                    provenance));
        } catch (RuntimeException e) {
            settled.complete(unprepared(e, provenance));
        } catch (Error fatal) {
            settled.completeExceptionally(fatal);
            throw fatal;
        }
        return settled;
    }

    /// Nothing has been sent, and the same payload would fail the same way again.
    private static DeliveryResult unprepared(RuntimeException failure, Provenance provenance) {
        return DeliveryResult.permanentFrom("failed to prepare the OTLP request", failure, provenance);
    }

    /// Waits for the exports accepted before this call to settle.
    ///
    /// @throws TimeoutException when the budget ran out first; the exports go on
    public void flush(TimeBudget budget) throws InterruptedException, TimeoutException {
        awaitSettled(List.copyOf(inFlight), budget);
    }

    private static void awaitSettled(List<ExportDelivery> deliveries, TimeBudget budget)
            throws InterruptedException, TimeoutException {
        var all = CompletableFuture.allOf(
                deliveries.stream().map(ExportDelivery::settled).toArray(CompletableFuture[]::new));
        try {
            all.get(budget.remainingNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException late) {
            var unsettled = deliveries.stream().filter(delivery -> !delivery.settled().isDone()).count();
            throw new TimeoutException(unsettled + " exports in flight did not settle in time");
        } catch (ExecutionException settled) {
            // How an export ended is its caller's to handle.
        }
    }

    /// Waits for the exports in flight and closes the connections. Exports that have not settled when the
    /// budget is spent end with a retryable `SHUTDOWN` result. A second call only waits for the first.
    ///
    /// @throws TimeoutException when exports had to be ended
    public void shutdown(TimeBudget budget) throws InterruptedException, TimeoutException {
        if (!beginShutdown()) {
            if (!stopped.await(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException("the exporter was still shutting down at the deadline");
            }
            return;
        }
        var deliveries = List.copyOf(inFlight);
        try {
            awaitSettled(deliveries, budget);
        } finally {
            deliveries.forEach(ExportDelivery::abandon);
            try {
                if (wire != null) {
                    wire.close(budget);
                }
            } finally {
                stopped.countDown();
            }
        }
    }

    /// Refuses further exports, so that whoever began the shutdown sees every export there will be.
    private synchronized boolean beginShutdown() {
        var first = !closing;
        closing = true;
        return first;
    }
}
