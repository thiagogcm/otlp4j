package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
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
    private final OtlpExporterConfig config;
    private final Consumer<String> onRetry;
    private final Provenance provenance;
    private final TimeBudget budget;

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

    DeliveryResult run(Wire.Request request) throws InterruptedException {
        for (var attempt = 1; ; attempt++) {
            var timeout = Math.min(
                    budget.remainingNanos(), TimeUnit.NANOSECONDS.convert(config.timeout().perAttempt()));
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
                    var wait = decision.waitAfter(attempt, config.retry().backoff());
                    if (!decision.retryable() || attempt >= config.retry().maxAttempts()
                            || wait.compareTo(budget.remaining()) >= 0) {
                        return decision.toResult(failure.message(), failure.cause(), provenance);
                    }
                    log.debug("exporter {} repeats a {} request in {} ms, after attempt {}: {}",
                            provenance.componentId(), provenance.signal(), wait.toMillis(), attempt,
                            failure.message());
                    Thread.sleep(wait);
                    onRetry.accept(failure.message());
                }
            }
        }
    }

    private DeliveryResult timedOut(@Nullable Throwable cause) {
        return new DeliveryResult.Rejected(Disposition.RETRYABLE, DeliveryReason.TIMEOUT,
                "OTLP export exceeded the total deadline", cause, null, provenance);
    }
}
