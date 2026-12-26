package dev.nthings.otlp4j.core.policy;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/// How long to wait between attempts: exponentially longer, up to a maximum, with jitter.
///
/// @param initial    the wait after the first attempt
/// @param multiplier how much each wait grows, at least `1.0`
/// @param jitter     how much a wait may vary, as a fraction in `[0, 1]`
/// @param max        the longest wait
public record BackoffPolicy(Duration initial, double multiplier, double jitter, Duration max) {

    private static final BackoffPolicy DEFAULT =
            new BackoffPolicy(Duration.ofSeconds(1), 1.5, 0.5, Duration.ofSeconds(5));

    /// Rejects values out of range.
    public BackoffPolicy {
        if (initial.isNegative() || initial.isZero()) {
            throw new IllegalArgumentException("initial backoff must be > 0");
        }
        if (max.compareTo(initial) < 0) {
            throw new IllegalArgumentException("max backoff must be >= initial");
        }
        if (multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be >= 1.0, got " + multiplier);
        }
        if (jitter < 0.0 || jitter > 1.0) {
            throw new IllegalArgumentException("jitter must be in [0, 1], got " + jitter);
        }
    }

    /// The wait after a failed attempt, never longer than `max`.
    ///
    /// @param attempt the number of the attempt that failed, counted from one
    public Duration delay(int attempt) {
        // Unlike Duration.toNanos, this takes a maximum of any length, such as that of ChronoUnit.FOREVER.
        var cap = (double) TimeUnit.NANOSECONDS.convert(max);
        var base = Math.min(cap, TimeUnit.NANOSECONDS.convert(initial) * Math.pow(multiplier, attempt - 1));
        var spread = 1.0 - jitter + 2.0 * jitter * ThreadLocalRandom.current().nextDouble();
        return Duration.ofNanos((long) Math.min(cap, base * spread));
    }

    /// One second, growing by 1.5 up to five seconds, with a jitter of 0.5.
    public static BackoffPolicy defaults() {
        return DEFAULT;
    }

    /// Sets the first and the longest wait, because one bounds the other.
    public BackoffPolicy withDelays(Duration initial, Duration max) {
        return new BackoffPolicy(initial, multiplier, jitter, max);
    }

    public BackoffPolicy withMultiplier(double multiplier) {
        return new BackoffPolicy(initial, multiplier, jitter, max);
    }

    public BackoffPolicy withJitter(double jitter) {
        return new BackoffPolicy(initial, multiplier, jitter, max);
    }
}
