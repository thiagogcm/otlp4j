package dev.nthings.otlp4j.core.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.slf4j.Marker;
import org.slf4j.event.Level;
import org.slf4j.helpers.LegacyAbstractLogger;

class LogThrottleTest {

    private final AtomicLong now = new AtomicLong();
    private final LogThrottle throttle = new LogThrottle(now::get);

    @Test
    void aRepeatedMessageIsAWarningOnlyEveryTenSeconds() {
        var log = new Recording();

        throttle.warn(log).log("first");
        now.addAndGet(Duration.ofSeconds(9).toNanos());
        throttle.warn(log).log("second");
        now.addAndGet(Duration.ofSeconds(1).toNanos());
        throttle.warn(log).log("third");
        throttle.warn(log).log("fourth");

        assertThat(log.lines).containsExactly("WARN first", "DEBUG second", "WARN third", "DEBUG fourth");
    }

    private static final class Recording extends LegacyAbstractLogger {

        private static final long serialVersionUID = 1L;

        private final transient List<String> lines = new ArrayList<>();

        @Override
        protected void handleNormalizedLoggingCall(Level level, @Nullable Marker marker, String message,
                Object @Nullable [] arguments, @Nullable Throwable failure) {
            lines.add(level + " " + message);
        }

        @Override
        protected @Nullable String getFullyQualifiedCallerName() {
            return null;
        }

        @Override
        public boolean isTraceEnabled() {
            return true;
        }

        @Override
        public boolean isDebugEnabled() {
            return true;
        }

        @Override
        public boolean isInfoEnabled() {
            return true;
        }

        @Override
        public boolean isWarnEnabled() {
            return true;
        }

        @Override
        public boolean isErrorEnabled() {
            return true;
        }
    }
}
