package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.codec.SignalCodec;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.internal.Wire.Outcome;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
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
public final class OtlpClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(OtlpClient.class);

    private final OtlpExporterConfig config;
    private final ExporterMetrics metrics;
    private final RequestEncoder encoder;
    private final Set<Delivery> inFlight = ConcurrentHashMap.newKeySet();
    private @Nullable Wire wire;
    private boolean closing;
    private @Nullable CompletionStage<Void> shutdownStage;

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
            Payload<T> payload, ClientMetadata client, Provenance provenance, Duration budget) {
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
        private final long endsAt;
        private final CompletableFuture<DeliveryResult> settled = new CompletableFuture<>();

        /// The attempt or the wait under way, which has no purpose once the delivery has settled.
        private volatile @Nullable CompletableFuture<?> step;

        Delivery(Wire wire, Provenance provenance, Duration budget) {
            this.wire = wire;
            this.provenance = provenance;
            this.endsAt = System.nanoTime() + TimeUnit.NANOSECONDS.convert(budget);
        }

        void start(Wire.Request request) {
            settled.completeOnTimeout(timedOut(null), remaining(), TimeUnit.NANOSECONDS);
            settled.whenComplete((result, failure) -> cancel(step));
            attempt(request, 1);
        }

        private void attempt(Wire.Request request, int number) {
            var timeout = Math.min(remaining(), TimeUnit.NANOSECONDS.convert(config.timeout().perAttempt()));
            if (timeout <= 0) {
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
            var remaining = remaining();
            if (remaining <= 0) {
                settled.complete(timedOut(failure.cause()));
                return;
            }
            var decision = failure.decision();
            var wait = decision.waitAfter(failed, config.retry().backoff());
            if (!decision.retryable() || failed >= config.retry().maxAttempts()
                    || wait.compareTo(Duration.ofNanos(remaining)) >= 0) {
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

        private long remaining() {
            return endsAt - System.nanoTime();
        }

        private DeliveryResult timedOut(@Nullable Throwable cause) {
            return new DeliveryResult.Rejected(Disposition.RETRYABLE, DeliveryReason.TIMEOUT,
                    "OTLP export exceeded the total deadline", cause, null, provenance);
        }
    }

    /// Waits for the exports accepted before this call; the client keeps no buffer of its own.
    ///
    /// @param timeout how long to wait
    /// @return a stage that completes once they have settled
    public CompletionStage<FlushReport> flush(Duration timeout) {
        var nanos = nanos(timeout);
        return settled(List.copyOf(inFlight)).thenApply(ignored -> FlushReport.empty())
                .orTimeout(nanos, TimeUnit.NANOSECONDS);
    }

    private static CompletableFuture<Void> settled(List<Delivery> deliveries) {
        return CompletableFuture.allOf(deliveries.stream()
                .map(delivery -> delivery.settled.handle((result, failure) -> null))
                .toArray(CompletableFuture[]::new));
    }

    /// Shuts down with a ten-second grace, and throws when that was not enough.
    @Override
    public void close() {
        shutdown(Duration.ofSeconds(10)).toCompletableFuture().join();
    }

    /// Waits for the exports in flight and closes the connections, all within `timeout`. Exports that
    /// have not settled by then end with a retryable `SHUTDOWN` result, and the stage fails.
    ///
    /// @param timeout the time the shutdown may take
    /// @return a stage that completes when the client has stopped
    public synchronized CompletionStage<Void> shutdown(Duration timeout) {
        var endsAt = System.nanoTime() + nanos(timeout);
        if (shutdownStage != null) {
            return shutdownStage;
        }
        closing = true;
        var stopping = wire;
        if (stopping == null) {
            shutdownStage = CompletableFuture.completedFuture(null);
            return shutdownStage;
        }
        var deliveries = List.copyOf(inFlight);
        shutdownStage = CompletableFuture.runAsync(() -> {
            try {
                try {
                    settled(deliveries).get(endsAt - System.nanoTime(), TimeUnit.NANOSECONDS);
                } finally {
                    deliveries.forEach(delivery -> delivery.settled.complete(
                            DeliveryResult.shuttingDown("exporter stopped before the export ended", delivery.provenance)));
                    stopping.close(Duration.ofNanos(Math.max(0, endsAt - System.nanoTime())));
                }
            } catch (TimeoutException e) {
                log.warn("the exports in flight did not settle within the shutdown timeout of {}", timeout);
                throw new CompletionException(e);
            } catch (InterruptedException | ExecutionException e) {
                throw new CompletionException(e);
            }
        }, task -> Thread.ofVirtual().name("otlp-client-shutdown").start(task));
        return shutdownStage;
    }

    private static long nanos(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be non-negative");
        }
        return TimeUnit.NANOSECONDS.convert(timeout);
    }
}
