package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.transport.internal.client.Wire.Outcome;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// One export: its attempts and the waits between them, until an attempt settles the request or the retry policy or
/// the time budget runs out.
final class ExportDelivery {

    private static final Logger log = LoggerFactory.getLogger(ExportDelivery.class);

    private final Wire wire;
    private final ComponentId exporter;
    private final ExporterSettings settings;
    private final Consumer<String> onRetry;
    private final TimeBudget budget;

    /// @param onRetry told of each attempt after the first, with why the one before it failed
    ExportDelivery(Wire wire, ComponentId exporter, ExporterSettings settings, Consumer<String> onRetry,
            TimeBudget budget) {
        this.wire = wire;
        this.exporter = exporter;
        this.settings = settings;
        this.onRetry = onRetry;
        this.budget = budget;
    }

    DeliveryResult run(Wire.Request request) throws InterruptedException {
        for (var attempt = 1; ; attempt++) {
            // A wire notices an interruption only once it waits for the answer, when the request may have left.
            if (Thread.interrupted()) {
                throw new InterruptedException("the export was abandoned before it was sent");
            }
            var timeout = Math.min(
                    budget.remainingNanos(), TimeUnit.NANOSECONDS.convert(settings.attemptTimeout()));
            if (timeout == 0) {
                return timedOut(null);
            }
            switch (wire.send(request, Duration.ofNanos(timeout))) {
                case Outcome.Settled(var result) -> {
                    return result;
                }
                case Outcome.Failed failure -> {
                    if (budget.isSpent()) {
                        return timedOut(failure.cause());
                    }
                    var decision = failure.decision();
                    var wait = decision.waitAfter(attempt, settings.retry().backoff());
                    if (!decision.retryable() || attempt >= settings.retry().maxAttempts()
                            || wait.compareTo(budget.remaining()) >= 0) {
                        return decision.toResult(failure.message(), failure.cause());
                    }
                    log.debug("exporter {} repeats a {} request in {} ms, after attempt {}: {}",
                            exporter, request.signal(), wait.toMillis(), attempt, failure.message());
                    Thread.sleep(wait);
                    onRetry.accept(failure.message());
                }
            }
        }
    }

    private DeliveryResult timedOut(@Nullable Throwable cause) {
        return new DeliveryResult.Rejected(Disposition.RETRYABLE, DeliveryReason.TIMEOUT,
                "OTLP export exceeded the total deadline", cause, null);
    }
}
