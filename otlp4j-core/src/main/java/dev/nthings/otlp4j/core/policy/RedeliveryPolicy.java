package dev.nthings.otlp4j.core.policy;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

/// How a delivery queue repeats a request that failed retryably. [RetryPolicy] governs the short loop within
/// one export; this one governs the long loop around it, which carries acknowledged telemetry through an
/// outage.
///
/// A request is given up as soon as the next wait would end after `maxElapsed`. The wait is the longer of the
/// backoff and what the destination asked for.
///
/// @param maxElapsed how long to go on, from the first attempt
public record RedeliveryPolicy(BackoffPolicy backoff, Duration maxElapsed) {

    private static final RedeliveryPolicy DEFAULT = new RedeliveryPolicy(
            BackoffPolicy.defaults().withDelays(Duration.ofSeconds(5), Duration.ofSeconds(30)), Duration.ofMinutes(5));

    /// Rejects nulls and an empty budget.
    public RedeliveryPolicy {
        Objects.requireNonNull(backoff, "backoff");
        if (maxElapsed == null || maxElapsed.isNegative() || maxElapsed.isZero()) {
            throw new IllegalArgumentException("maxElapsed must be > 0");
        }
    }

    /// The Collector's defaults: five seconds, growing by 1.5 up to thirty seconds, with a jitter of 0.5, for five
    /// minutes.
    public static RedeliveryPolicy defaults() {
        return DEFAULT;
    }

    public RedeliveryPolicy withBackoff(BackoffPolicy backoff) {
        return new RedeliveryPolicy(backoff, maxElapsed);
    }

    public RedeliveryPolicy withMaxElapsed(Duration maxElapsed) {
        return new RedeliveryPolicy(backoff, maxElapsed);
    }

    /// Never gives up. The queue then holds its telemetry until the destination returns.
    public RedeliveryPolicy withoutTimeLimit() {
        return withMaxElapsed(ChronoUnit.FOREVER.getDuration());
    }
}
