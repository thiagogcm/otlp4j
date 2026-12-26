package dev.nthings.otlp4j.core.telemetry;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.event.Level;
import org.slf4j.spi.LoggingEventBuilder;

/// Keeps a warning that every request can repeat from flooding the log: one gets through every 30 seconds, and
/// those in between are logged at debug.
public final class LogThrottle {

    /// How long a warning stands for those that follow it.
    public static final Duration INTERVAL = Duration.ofSeconds(30);

    private final AtomicLong nextWarning = new AtomicLong(System.nanoTime());

    /// Starts a message on `log`, at the level it is due.
    public LoggingEventBuilder warn(Logger log) {
        var now = System.nanoTime();
        var due = nextWarning.get();
        var isDue = now - due >= 0 && nextWarning.compareAndSet(due, now + INTERVAL.toNanos());
        return log.atLevel(isDue ? Level.WARN : Level.DEBUG);
    }
}
