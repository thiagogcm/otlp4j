package dev.nthings.otlp4j.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import dev.nthings.otlp4j.service.Fakes.Fault;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/// What a gateway does when one of its components fails or hangs.
class GatewayFailureTest {

    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);

    private final Fakes fakes = new Fakes();

    private GatewayBuilder gateway(Fault ofReceiver, Fault ofExporter) {
        var builder = Gateway.builder();
        builder.traces()
                .from(builder.receiver(fakes.receiver(ofReceiver)))
                .to(builder.exporter(fakes.exporter("sink", ofExporter)));
        return builder;
    }

    @Test
    void aComponentThatFailsToStopDoesNotKeepTheOthersFromStopping() {
        var gateway = gateway(Fault.NONE, Fault.SHUTDOWN).start();

        assertThatThrownBy(gateway::close).isInstanceOf(GatewayLifecycleException.class)
                .hasRootCauseMessage("SHUTDOWN of sink failed on purpose");
        assertThat(fakes.events("shutdown")).containsExactly("receiver", "sink");
    }

    @Test
    void aFlushThatFailsNamesTheComponent() {
        try (var gateway = gateway(Fault.NONE, Fault.FLUSH).start()) {
            var failure = catchThrowableOfType(
                    GatewayLifecycleException.class, () -> gateway.flush(FIVE_SECONDS));

            assertThat(failure.component()).hasToString("sink");
        }
    }

    @Test
    void aStartThatTakesTooLongStopsWhatHadStarted() {
        // The receiver starts last, so the exporter is running when it hangs.
        var gateway = gateway(Fault.HANGING_START, Fault.NONE).startTimeout(Duration.ofMillis(100));

        var failure = catchThrowableOfType(GatewayLifecycleException.class, gateway::start);

        assertThat(failure.component()).hasToString("receiver");
        assertThat(fakes.events("shutdown")).contains("sink");
    }
}
