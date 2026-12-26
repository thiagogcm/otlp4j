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
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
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

    @DisplayName("a connection that goes silent without closing is replaced after the export that times out on it")
    @ParameterizedTest
    @EnumSource
    void silentConnection(OtlpProtocol protocol) throws Exception {
        var received = new CopyOnWriteArrayList<TracesData>();
        var receiver = cleanup.server(Loopback.receiver(protocol)
                .open(SignalConsumers.of(TRACES, Consumers.collecting(received))));
        try (var network = new Network(receiver.port())) {
            var client = cleanup.client(Loopback.exporter(protocol, network.port())
                    .withTimeout(Duration.ofSeconds(2)).open());
            assertThat(client.export(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);

            network.forgetConnections();

            assertThat(client.export(BATCH)).isInstanceOf(DeliveryResult.Rejected.class);
            assertThat(client.export(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(received).hasSize(2);
        }
    }

    @DisplayName("OTLP/gRPC: a request that times out while others are answered does not cost the connection")
    @Test
    void slowRequest() throws Exception {
        var slowArrived = new CountDownLatch(1);
        var receiver = cleanup.server(Loopback.receiver(OtlpProtocol.GRPC)
                .open(SignalConsumers.of(TRACES, (_, _) -> {
                    if (slowArrived.getCount() > 0) {
                        slowArrived.countDown();
                        return Consumers.await(new CompletableFuture<>());
                    }
                    return DeliveryResult.accepted();
                })));
        try (var network = new Network(receiver.port())) {
            var client = cleanup.client(Loopback.exporter(OtlpProtocol.GRPC, network.port())
                    .withTimeout(Duration.ofSeconds(2)).open());
            var slow = Background.call(() -> client.export(BATCH));
            assertThat(slowArrived.await(5, TimeUnit.SECONDS)).isTrue();

            assertThat(client.export(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(slow.get(5, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Rejected.class);
            assertThat(client.export(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);

            assertThat(network.connections()).isOne();
        }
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

    /// Carries connections to an endpoint, and can stop carrying the open ones without closing them, as a load balancer
    /// does that forgets them.
    private static final class Network implements AutoCloseable {

        private final ServerSocket entrance = new ServerSocket(0, 5, InetAddress.getLoopbackAddress());
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private final Set<Socket> forgotten = ConcurrentHashMap.newKeySet();

        Network(int endpoint) throws IOException {
            Background.run(() -> {
                while (true) {
                    var near = entrance.accept();
                    var far = new Socket(InetAddress.getLoopbackAddress(), endpoint);
                    sockets.addAll(List.of(near, far));
                    Background.run(() -> carry(near, far));
                    Background.run(() -> carry(far, near));
                }
            });
        }

        int port() {
            return entrance.getLocalPort();
        }

        /// How many connections it has carried.
        int connections() {
            return sockets.size() / 2;
        }

        void forgetConnections() {
            forgotten.addAll(sockets);
        }

        private void carry(Socket from, Socket to) throws IOException {
            var buffer = new byte[8192];
            for (int read; (read = from.getInputStream().read(buffer)) >= 0; ) {
                if (!forgotten.contains(from)) {
                    to.getOutputStream().write(buffer, 0, read);
                }
            }
        }

        @Override
        public void close() throws IOException {
            entrance.close();
            for (var socket : sockets) {
                socket.close();
            }
        }
    }
}
