package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.internal.client.Wire.Outcome;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// One export. Its attempts, and the waits between them, follow one another, and each step starts from the
/// completion of the one before, until an attempt settles the request or the retry policy or the time
/// budget runs out.
final class ExportDelivery {

    private static final Logger log = LoggerFactory.getLogger(ExportDelivery.class);

    private final Wire wire;
    private final OtlpExporterConfig config;
    private final Consumer<String> onRetry;
    private final Provenance provenance;
    private final TimeBudget budget;
    private final CompletableFuture<DeliveryResult> settled = new CompletableFuture<>();

    /// The attempt or the wait under way, which has no purpose once the delivery has settled.
    private volatile @Nullable CompletableFuture<?> step;

    /// @param onRetry    told of each attempt after the first, with why the one before it failed
    /// @param provenance the exporter and signal the result is attributed to
    ExportDelivery(Wire wire, OtlpExporterConfig config, Consumer<String> onRetry, Provenance provenance,
            TimeBudget budget) {
        this.wire = wire;
        this.config = config;
        this.onRetry = onRetry;
        this.provenance = provenance;
        this.budget = budget;
    }

    /// Completes with the outcome of the export. Completing or cancelling it from outside ends the export.
    CompletableFuture<DeliveryResult> settled() {
        return settled;
    }

    void start(Wire.Request request) {
        settled.completeOnTimeout(timedOut(null), budget.remainingNanos(), TimeUnit.NANOSECONDS);
        settled.whenComplete((_, _) -> cancel(step));
        attempt(request, 1);
    }

    /// Ends an export that has not settled, because the exporter stops.
    void abandon() {
        settled.complete(DeliveryResult.shuttingDown("exporter stopped before the export ended", provenance));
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
        log.debug("exporter {} repeats a {} request in {} ms, after attempt {}: {}", provenance.componentId(),
                provenance.signal(), wait.toMillis(), failed, failure.message());
        var waiting = new CompletableFuture<Void>().completeOnTimeout(null, wait.toNanos(), TimeUnit.NANOSECONDS);
        enter(waiting);
        waiting.thenRun(() -> {
            onRetry.accept(failure.message());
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
