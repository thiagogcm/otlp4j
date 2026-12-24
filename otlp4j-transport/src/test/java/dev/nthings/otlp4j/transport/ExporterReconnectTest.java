package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// What an exporter does with its connections when the endpoint goes away and comes back.
@Timeout(60)
@DisplayName("exporter connections")
class ExporterReconnectTest {

    private static final TracesData BATCH = Fixtures.traceData(Fixtures.span("op", Span.Kind.SERVER));

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @DisplayName("the first export after an outage reaches the endpoint within its retries")
    @ParameterizedTest
    @EnumSource
    void endpointComesBack(OtlpProtocol protocol) throws Exception {
        int port;
        try (var reserved = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = reserved.getLocalPort();
        }
        var client = client(protocol, port, 3);
        for (var i = 0; i < 5; i++) {
            assertThat(client.export(BATCH)).isInstanceOf(DeliveryResult.Rejected.class);
        }

        cleanup.server(OtlpReceiver.of(protocol).withPort(port).open(SignalConsumers.of(TRACES, Consumers.accepting())));

        assertThat(client.export(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);
    }

    @DisplayName("OTLP/HTTP: exports share a connection, and one the endpoint drops is replaced")
    @Test
    void httpConnectionReuse() throws Exception {
        try (var endpoint = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
            var client = client(OtlpProtocol.HTTP, endpoint.getLocalPort(), 2);
            var served = CompletableFuture.supplyAsync(() -> {
                try (var first = endpoint.accept()) {
                    answer(first);
                    answer(first);
                    // The third request gets no answer: the endpoint closes the connection on it.
                    readRequest(first.getInputStream());
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
                try (var second = endpoint.accept()) {
                    answer(second);
                    return true;
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            });

            for (var i = 0; i < 3; i++) {
                assertThat(client.export(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);
            }
            assertThat(served.get(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void answer(Socket connection) throws IOException {
        readRequest(connection.getInputStream());
        connection.getOutputStream().write(
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
    }

    private static void readRequest(InputStream in) throws IOException {
        var head = new StringBuilder();
        while (head.indexOf("\r\n\r\n") < 0) {
            head.append((char) in.read());
        }
        var length = head.toString().toLowerCase(Locale.ROOT).split("content-length: ")[1].split("\r\n")[0];
        in.readNBytes(Integer.parseInt(length));
    }

    private static OtlpClient client(OtlpProtocol protocol, int port, int maxAttempts) {
        var retry = new RetryPolicy(
                maxAttempts, new BackoffPolicy(Duration.ofMillis(50), 1.0, 0.0, Duration.ofMillis(50)), false);
        return cleanup.client(Loopback.exporter(protocol, port).withRetry(retry).open());
    }
}
