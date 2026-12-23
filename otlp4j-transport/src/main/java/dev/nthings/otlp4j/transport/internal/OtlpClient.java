package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.codec.SignalCodec;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.internal.Wire.Outcome;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Delivers payloads to one endpoint, whichever protocol it speaks. It prepares each request on the
/// calling thread, has the configured [Wire] make one attempt after another until an attempt settles
/// the request or the retry policy or the time budget runs out, and drains what is in flight at
/// shutdown.
///
/// Every outcome of the wire is a typed [DeliveryResult]. What the last attempt ended with is classified
/// by the decision of [RetryRules] that the retry loop used, so the result tells the caller whether
/// sending the payload again can help.
///
/// **Internal.** Part of the transport layer.
public final class OtlpClient {

    private static final Logger log = LoggerFactory.getLogger(OtlpClient.class);

    private final OtlpExporterConfig config;
    private final ExporterMetrics metrics;
    private final RequestEncoder encoder;
    private final Set<Delivery> inFlight = ConcurrentHashMap.newKeySet();
    private final CountDownLatch stopped = new CountDownLatch(1);
    private @Nullable Wire wire;
    private boolean closing;

    /// Builds a client; it acquires network resources only on [#start()].
    ///
    /// @param config  the exporter config
    /// @param metrics the exporter's instrument owner
    public OtlpClient(OtlpExporterConfig config, ExporterMetrics metrics) {
        this.config = config;
        this.metrics = metrics;
        this.encoder = new RequestEncoder(config.maxRequestBytes(), config.compression() == Compression.GZIP);
    }

    /// Creates the protocol's resources, without connecting. Idempotent until shutdown begins.
    ///
    /// @throws IllegalArgumentException when the TLS material is incomplete or invalid
    public synchronized void start() {
        if (closing) {
            throw new IllegalStateException("exporter is already stopped");
        }
        if (wire == null) {
            wire = switch (config.protocol()) {
                case GRPC -> new GrpcWire(config);
                case HTTP_PROTOBUF -> new HttpWire(config);
            };
        }
    }

    /// Whether the client has started and shutdown has not begun.
    ///
    /// @return true while the client accepts exports
    public synchronized boolean isStarted() {
        return wire != null && !closing;
    }

    /// Exports one `payload`. Never throws an exception, and the stage completes exceptionally only for
    /// an exporter that was never started: any other failure is a typed result.
    ///
    /// @param payload    the payload to export
    /// @param client     the metadata of the client that sent it, for the headers the config forwards
    /// @param provenance the provenance to attribute the result to
    /// @param budget     the time the export may take, retries included
    /// @return a stage completing with the export outcome; cancelling its future abandons the export
    public <T> CompletionStage<DeliveryResult> export(
            Payload<T> payload, ClientMetadata client, Provenance provenance, TimeBudget budget) {
        final Delivery delivery;
        synchronized (this) {
            if (closing) {
                return CompletableFuture.completedFuture(
                        DeliveryResult.shuttingDown("exporter is stopping", provenance));
            }
            if (wire == null) {
                return CompletableFuture.failedFuture(new IllegalStateException("exporter has not been started"));
            }
            // Under the lock, so that shutdown waits for every export that was accepted.
            delivery = new Delivery(wire, provenance, budget);
            inFlight.add(delivery);
        }
        var settled = delivery.settled;
        settled.whenComplete((result, failure) -> inFlight.remove(delivery));
        try {
            delivery.start(new Wire.Request(
                    SignalCodec.forDescriptor(payload.signal()), encoder.encode(PayloadWire.bytes(payload)),
                    ExportHeaders.resolve(config, client), provenance));
        } catch (RuntimeException e) {
            // Nothing has been sent, and the same request would fail the same way again.
            settled.complete(DeliveryResult.permanentFrom("failed to prepare the OTLP request", e, provenance));
        } catch (Error fatal) {
            settled.completeExceptionally(fatal);
            throw fatal;
        }
        return settled;
    }

    /// One export. Its attempts, and the waits between them, follow one another, and each step starts
    /// from the completion of the one before.
    private final class Delivery {

        private final Wire wire;
        private final Provenance provenance;
        private final TimeBudget budget;
        private final CompletableFuture<DeliveryResult> settled = new CompletableFuture<>();

        /// The attempt or the wait under way, which has no purpose once the delivery has settled.
        private volatile @Nullable CompletableFuture<?> step;

        Delivery(Wire wire, Provenance provenance, TimeBudget budget) {
            this.wire = wire;
            this.provenance = provenance;
            this.budget = budget;
        }

        void start(Wire.Request request) {
            settled.completeOnTimeout(timedOut(null), budget.remainingNanos(), TimeUnit.NANOSECONDS);
            settled.whenComplete((result, failure) -> cancel(step));
            attempt(request, 1);
        }

        private void attempt(Wire.Request request, int number) {
            var timeout = Math.min(budget.remainingNanos(), TimeUnit.NANOSECONDS.convert(config.timeout().perAttempt()));
            if (timeout == 0) {
                settled.complete(timedOut(null));
            }
            if (settled.isDone()) {
                return;
            }
            var attempt = wire.send(request, Duration.ofNanos(timeout));
            enter(attempt);
            attempt.thenAccept(outcome -> {
                switch (outcome) {
                    case Outcome.Settled(var result) -> settled.complete(result);
                    case Outcome.Failed failure -> retry(request, number, failure);
                }
            });
        }

        private void retry(Wire.Request request, int failed, Outcome.Failed failure) {
            if (budget.isSpent()) {
                settled.complete(timedOut(failure.cause()));
                return;
            }
            var decision = failure.decision();
            var wait = decision.waitAfter(failed, config.retry().backoff());
            if (!decision.retryable() || failed >= config.retry().maxAttempts()
                    || wait.compareTo(budget.remaining()) >= 0) {
                settled.complete(decision.toResult(failure.message(), failure.cause(), provenance));
                return;
            }
            var waiting = new CompletableFuture<Void>().completeOnTimeout(null, wait.toNanos(), TimeUnit.NANOSECONDS);
            enter(waiting);
            waiting.thenRun(() -> {
                metrics.recordRetries(provenance.signal(), 1);
                attempt(request, failed + 1);
            });
        }

        private void enter(CompletableFuture<?> next) {
            step = next;
            if (settled.isDone()) {
                cancel(next);
            }
        }

        private static void cancel(@Nullable CompletableFuture<?> step) {
            if (step != null) {
                step.cancel(false);
            }
        }

        private DeliveryResult timedOut(@Nullable Throwable cause) {
            return new DeliveryResult.Rejected(Disposition.RETRYABLE, DeliveryReason.TIMEOUT,
                    "OTLP export exceeded the total deadline", cause, null, provenance);
        }
    }

    /// Waits for the exports accepted before this call to settle.
    ///
    /// @throws TimeoutException when the budget ran out first; the exports go on
    public void flush(TimeBudget budget) throws InterruptedException, TimeoutException {
        awaitSettled(List.copyOf(inFlight), budget);
    }

    private static void awaitSettled(List<Delivery> deliveries, TimeBudget budget)
            throws InterruptedException, TimeoutException {
        var all = CompletableFuture.allOf(deliveries.stream()
                .map(delivery -> delivery.settled).toArray(CompletableFuture[]::new));
        try {
            all.get(budget.remainingNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException late) {
            throw new TimeoutException("exports in flight did not settle in time");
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
        } catch (TimeoutException late) {
            log.warn("the exports in flight did not settle before the shutdown deadline");
            throw late;
        } finally {
            deliveries.forEach(delivery -> delivery.settled.complete(
                    DeliveryResult.shuttingDown("exporter stopped before the export ended", delivery.provenance)));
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
