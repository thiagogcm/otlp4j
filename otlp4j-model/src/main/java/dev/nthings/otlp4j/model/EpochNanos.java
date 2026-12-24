package dev.nthings.otlp4j.model;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

/// Converts between an [Instant] and the nanoseconds since the epoch that OTLP carries.
final class EpochNanos {

    private static final long NANOS_PER_SECOND = TimeUnit.SECONDS.toNanos(1);

    private EpochNanos() {}

    /// @throws ArithmeticException for an instant after the year 2262, which does not fit
    static long of(Instant instant) {
        return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), NANOS_PER_SECOND), instant.getNano());
    }

    static Instant toInstant(long epochNanos) {
        return Instant.ofEpochSecond(0, epochNanos);
    }
}
