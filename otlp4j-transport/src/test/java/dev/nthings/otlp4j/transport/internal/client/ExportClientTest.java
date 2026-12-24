package dev.nthings.otlp4j.transport.internal.client;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class ExportClientTest {

    private static final TimeBudget BUDGET = TimeBudget.of(Duration.ofSeconds(5));

    @Test
    void aClientThatWasShutDownDoesNotStartAgain() throws Exception {
        var client = new ExportClient(ComponentContext.of("otlp"), ExporterSettings.defaults(OtlpProtocol.GRPC));
        client.start();
        client.shutdown(BUDGET);

        assertThatIllegalStateException().isThrownBy(client::start);
        assertThatCode(() -> client.shutdown(BUDGET)).doesNotThrowAnyException();
    }
}
