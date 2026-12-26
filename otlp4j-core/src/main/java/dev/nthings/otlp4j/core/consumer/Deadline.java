package dev.nthings.otlp4j.core.consumer;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/// The instant by which a delivery must be done.
public record Deadline(Instant at) {

    private static final Deadline NEVER = new Deadline(Instant.MAX);

    /// Rejects nulls.
    public Deadline {
        Objects.requireNonNull(at, "at");
    }

    /// A deadline `budget` from now on `clock`.
    public static Deadline after(Duration budget, Clock clock) {
        if (budget == null || budget.isNegative()) {
            throw new IllegalArgumentException("budget must be non-null and non-negative");
        }
        Objects.requireNonNull(clock, "clock");
        return new Deadline(clock.instant().plus(budget));
    }

    public static Deadline never() {
        return NEVER;
    }

    /// The time left on `clock`, negative once the deadline has passed.
    public Duration remaining(Clock clock) {
        Objects.requireNonNull(clock, "clock");
        return Duration.between(clock.instant(), at);
    }

    public boolean isExpired(Clock clock) {
        Objects.requireNonNull(clock, "clock");
        return this != NEVER && !clock.instant().isBefore(at);
    }
}
