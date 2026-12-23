package dev.nthings.otlp4j.core.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.slf4j.event.Level;

class LogThrottleTest {

    @Test
    void aRepeatedMessageIsAWarningOnlyOncePerInterval() {
        var now = new AtomicLong();
        var throttle = new LogThrottle(now::get);

        assertThat(throttle.level()).isEqualTo(Level.WARN);
        now.addAndGet(LogThrottle.INTERVAL.toNanos() - 1);
        assertThat(throttle.level()).isEqualTo(Level.DEBUG);
        now.addAndGet(1);
        assertThat(throttle.level()).isEqualTo(Level.WARN);
        assertThat(throttle.level()).isEqualTo(Level.DEBUG);
    }
}
