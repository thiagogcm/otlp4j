package dev.nthings.otlp4j.service;

import java.time.Duration;

/// How long a whole gateway may take to start and to shut down.
public record ServiceOptions(Duration startDeadline, Duration shutdownDeadline) {

    private static final Duration DEFAULT_START_DEADLINE = Duration.ofSeconds(30);

    private static final Duration DEFAULT_SHUTDOWN_DEADLINE = Duration.ofSeconds(30);

    /// Rejects durations that are not positive.
    public ServiceOptions {
        if (startDeadline == null || startDeadline.isNegative() || startDeadline.isZero()) {
            throw new IllegalArgumentException("startDeadline must be a positive duration");
        }
        if (shutdownDeadline == null || shutdownDeadline.isNegative() || shutdownDeadline.isZero()) {
            throw new IllegalArgumentException("shutdownDeadline must be a positive duration");
        }
    }

    /// Thirty seconds each.
    public static ServiceOptions defaults() {
        return new ServiceOptions(DEFAULT_START_DEADLINE, DEFAULT_SHUTDOWN_DEADLINE);
    }
}
