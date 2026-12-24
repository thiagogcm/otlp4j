package dev.nthings.otlp4j.core.policy;

import java.util.Objects;

/// How one export is repeated when it fails retryably.
///
/// @param maxAttempts             the number of attempts, at least one
/// @param respectServerRetryAfter whether to wait as long as the destination asks
public record RetryPolicy(int maxAttempts, BackoffPolicy backoff, boolean respectServerRetryAfter) {

    private static final RetryPolicy DEFAULT = new RetryPolicy(5, BackoffPolicy.defaults(), true);

    /// Rejects nulls and values out of range.
    public RetryPolicy {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1, got " + maxAttempts);
        }
        Objects.requireNonNull(backoff, "backoff");
    }

    /// Five attempts with the default backoff, waiting as long as the destination asks.
    public static RetryPolicy defaults() {
        return DEFAULT;
    }

    /// A single attempt.
    public static RetryPolicy none() {
        return DEFAULT.withMaxAttempts(1);
    }

    public RetryPolicy withMaxAttempts(int maxAttempts) {
        return new RetryPolicy(maxAttempts, backoff, respectServerRetryAfter);
    }

    public RetryPolicy withBackoff(BackoffPolicy backoff) {
        return new RetryPolicy(maxAttempts, backoff, respectServerRetryAfter);
    }

    /// Whether to wait as long as the destination asks, or only for the backoff.
    public RetryPolicy withRespectServerRetryAfter(boolean respect) {
        return new RetryPolicy(maxAttempts, backoff, respect);
    }
}
