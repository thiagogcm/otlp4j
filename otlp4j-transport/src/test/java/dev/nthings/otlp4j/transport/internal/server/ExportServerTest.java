package dev.nthings.otlp4j.transport.internal.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.Tls;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

@Timeout(60)
class ExportServerTest {

    private static final TimeBudget BUDGET = TimeBudget.of(Duration.ofSeconds(5));

    private static ExportServer server(Tls tls) {
        return new ExportServer(ComponentContext.of("otlp"),
                ReceiverSettings.defaults(OtlpProtocol.HTTP).with(draft -> {
                    draft.port = 0;
                    draft.tls = tls;
                }), SignalConsumers.none());
    }

    @Test
    void aServerThatWasShutDownDoesNotStart() throws Exception {
        var server = server(Tls.disabled());
        server.shutdown(BUDGET);

        assertThatIllegalStateException().isThrownBy(server::start);
    }

    @Test
    void aSecondStartKeepsTheBoundPort() throws Exception {
        var server = server(Tls.disabled());
        server.start();
        try {
            var port = server.port();
            server.start();

            assertThat(server.isStarted()).isTrue();
            assertThat(server.port()).isPositive().isEqualTo(port);
        } finally {
            server.shutdown(BUDGET);
        }
    }

    static List<Tls> withoutCertificate() {
        return List.of(Tls.systemTrust(), Tls.trust(Path.of("ca.pem")), Tls.trust(new byte[] {1}));
    }

    @ParameterizedTest
    @MethodSource("withoutCertificate")
    void tlsNeedsACertificate(Tls tls) {
        assertThatIllegalArgumentException().isThrownBy(server(tls)::start).withMessageContaining("certificate");
    }
}
