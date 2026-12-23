package dev.nthings.otlp4j.transport.internal.client;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.slf4j.Marker;
import org.slf4j.event.Level;
import org.slf4j.helpers.LegacyAbstractLogger;
import org.slf4j.helpers.MessageFormatter;

class OutageLogTest {

    private static final Provenance EXPORTER =
            new Provenance(ComponentId.parse("otlp/out"), ComponentKind.EXPORTER, SignalDescriptor.TRACES);
    private static final DeliveryResult UNREACHABLE = new DeliveryResult.Rejected(
            Disposition.RETRYABLE, DeliveryReason.DOWNSTREAM, "connection refused", null, null, EXPORTER);

    private final RecordingLogger log = new RecordingLogger();
    private final AtomicLong now = new AtomicLong();
    private final OutageLog outages = new OutageLog(log, EXPORTER.componentId(),
            OtlpExporterConfig.builder().endpoint("collector", 4317).build(), now::get);

    @Test
    void anOutageIsLoggedWhenItBeginsAndWhenItEnds() {
        outages.ended(DeliveryResult.accepted(EXPORTER));
        outages.ended(UNREACHABLE);
        outages.ended(UNREACHABLE);
        now.addAndGet(Duration.ofMinutes(5).toNanos());
        outages.ended(DeliveryResult.accepted(EXPORTER));
        outages.ended(DeliveryResult.accepted(EXPORTER));

        assertThat(log.from(Level.INFO)).containsExactly(
                "exporter otlp/out could not deliver traces to collector:4317: connection refused (failures in a row: 1)",
                "exporter otlp/out delivers to collector:4317 again, after 2 failed exports in 300 s");
    }

    @Test
    void aFailureOfTheExporterItselfIsNoOutage() {
        outages.ended(DeliveryResult.shuttingDown("exporter is stopping", EXPORTER));
        outages.ended(null);

        assertThat(log.from(Level.TRACE)).isEmpty();
    }

    /// Keeps what is logged through it.
    private static final class RecordingLogger extends LegacyAbstractLogger {

        private static final long serialVersionUID = 1L;

        private record Line(Level level, String message) {}

        private final transient List<Line> lines = new ArrayList<>();

        /// The messages logged at `least` or a more severe level.
        List<String> from(Level least) {
            return lines.stream()
                    .filter(line -> line.level().toInt() >= least.toInt())
                    .map(Line::message)
                    .toList();
        }

        @Override
        protected void handleNormalizedLoggingCall(Level level, @Nullable Marker marker, String pattern,
                Object @Nullable [] arguments, @Nullable Throwable failure) {
            lines.add(new Line(level, MessageFormatter.basicArrayFormat(pattern, arguments)));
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
