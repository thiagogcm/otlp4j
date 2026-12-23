package dev.nthings.otlp4j.core.component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/// The time an operation may take, counting from the moment it is created. Every step of the operation is
/// handed the same budget and sees what the steps before it left.
public final class TimeBudget {

    private final long endsAt;

    private TimeBudget(long nanos) {
        this.endsAt = System.nanoTime() + nanos;
    }

    /// Starts a budget of `total`. A total that does not fit in a `long` of nanoseconds never runs out in
    /// practice.
    ///
    /// @param total the time available from now on, not negative
    /// @return the budget
    public static TimeBudget of(Duration total) {
        if (total.isNegative()) {
            throw new IllegalArgumentException("a time budget must not be negative: " + total);
        }
        return new TimeBudget(TimeUnit.NANOSECONDS.convert(total));
    }

    /// The nanoseconds left, zero once the budget is spent.
    ///
    /// @return the nanoseconds left
    public long remainingNanos() {
        return Math.max(0, endsAt - System.nanoTime());
    }

    /// The time left, zero once the budget is spent.
    ///
    /// @return the time left
    public Duration remaining() {
        return Duration.ofNanos(remainingNanos());
    }

    /// Whether no time is left.
    ///
    /// @return true once the budget is spent
    public boolean isSpent() {
        return remainingNanos() == 0;
    }

    @Override
    public String toString() {
        return remaining() + " left";
    }
}
