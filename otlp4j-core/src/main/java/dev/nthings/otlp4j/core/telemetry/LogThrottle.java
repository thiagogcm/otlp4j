package dev.nthings.otlp4j.core.telemetry;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.event.Level;
import org.slf4j.spi.LoggingEventBuilder;

/// Keeps a warning that every request can repeat from flooding the log: one gets through every 30 seconds, and
/// those in between are logged at debug.
public final class LogThrottle {

    /// How long a warning stands for those that follow it.
    public static final Duration INTERVAL = Duration.ofSeconds(30);

    private final LongSupplier nanoTime;
    private final AtomicLong nextWarning;

    public LogThrottle() {
        this(System::nanoTime);
    }

    LogThrottle(LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        this.nextWarning = new AtomicLong(nanoTime.getAsLong());
    }

    /// Starts a message on `log`, at the level it is due.
    public LoggingEventBuilder warn(Logger log) {
        return log.atLevel(level());
    }

    Level level() {
        var now = nanoTime.getAsLong();
        var due = nextWarning.get();
        return now - due >= 0 && nextWarning.compareAndSet(due, now + INTERVAL.toNanos()) ? Level.WARN : Level.DEBUG;
    }
}
