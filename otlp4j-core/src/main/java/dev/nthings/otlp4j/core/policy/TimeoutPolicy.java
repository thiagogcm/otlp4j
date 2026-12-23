package dev.nthings.otlp4j.core.policy;

import java.time.Duration;

/// How long a delivery may take.
///
/// @param perAttempt after which one attempt is abandoned
/// @param total      after which the delivery is, over all attempts and the waits between them
public record TimeoutPolicy(Duration perAttempt, Duration total) {

    /// Rejects a total shorter than one attempt.
    public TimeoutPolicy {
        if (perAttempt == null || perAttempt.isNegative() || perAttempt.isZero()) {
            throw new IllegalArgumentException("perAttempt timeout must be > 0");
        }
        if (total == null || total.compareTo(perAttempt) < 0) {
            throw new IllegalArgumentException("total timeout must be >= perAttempt");
        }
    }
}
