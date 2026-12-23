package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.google.rpc.Status;
import dev.nthings.otlp4j.codec.SignalCodec;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/// What the OTLP/HTTP receiver answers, and how it treats the connection, seen from a plain socket.
@Timeout(60)
@DisplayName("OTLP/HTTP receiver")
class HttpReceiverWireTest {

    private static final byte[] TRACE = SignalCodec.TRACES.toProto(
            Fixtures.traceData(Fixtures.span("op", Span.Kind.SERVER))).toByteArray();

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @DisplayName("requests sent without waiting are answered in order")
    @Test
    void pipelinedRequests() throws Exception {
        try (var client = new Client(receiver(OtlpReceiverConfig.builder()).port())) {
            client.send(concat(
                    head("/v1/traces", "Content-Length: " + TRACE.length), TRACE,
                    head("/v1/unknown", "Content-Length: 0"),
                    head("/v1/traces", "Content-Length: 2"), new byte[] {0x0a, 0x7f},
                    head("/v1/traces", "Content-Length: " + TRACE.length), TRACE));

            assertThat(client.receive().status()).isEqualTo(200);
            assertThat(client.receive().status()).isEqualTo(404);
            assertThat(client.receive().status()).isEqualTo(400);
            assertThat(client.receive().status()).isEqualTo(200);
        }
    }

    @DisplayName("an oversized body is refused with 413, and the connection serves the next request")
    @Test
    void oversizedBody() throws Exception {
        try (var client = new Client(receiver(OtlpReceiverConfig.builder().maxInboundMessageSizeBytes(1_000)).port())) {
            client.send(head("/v1/traces", "Transfer-Encoding: chunked"));
            for (var i = 0; i < 20; i++) {
                client.send(concat("64\r\n".getBytes(US_ASCII), new byte[100], "\r\n".getBytes(US_ASCII)));
            }
            client.send("0\r\n\r\n".getBytes(US_ASCII));
            client.send(concat(head("/v1/traces", "Content-Length: " + TRACE.length), TRACE));

            var refused = client.receive();
            assertThat(refused.status()).isEqualTo(413);
            assertThat(Status.parseFrom(refused.body()).getMessage()).contains("1000 bytes");
            assertThat(client.receive().status()).isEqualTo(200);
        }
    }

    @DisplayName("bytes that are not HTTP get 400, and the connection is closed")
    @Test
    void notHttp() throws Exception {
        try (var client = new Client(receiver(OtlpReceiverConfig.builder()).port())) {
            client.send("hello, is this OTLP?\r\n\r\n".getBytes(US_ASCII));

            var refused = client.receive();
            assertThat(refused.status()).isEqualTo(400);
            assertThat(refused.headers()).containsEntry("connection", "close");
            assertThat(client.isClosedByServer()).isTrue();
        }
    }

    @DisplayName("a client that stops sending in the middle of a request is disconnected")
    @Test
    void stalledRequest() throws Exception {
        var config = OtlpReceiverConfig.builder().maxClientTimeout(Duration.ofMillis(200));
        try (var client = new Client(receiver(config).port())) {
            client.send(concat(head("/v1/traces", "Content-Length: " + TRACE.length), new byte[] {TRACE[0]}));

            assertThat(client.isClosedByServer()).isTrue();
        }
    }

    @DisplayName("a request that is still arriving when shutdown begins is served")
    @Test
    void shutdownDuringArrival() throws Exception {
        var receiver = receiver(OtlpReceiverConfig.builder());
        var port = receiver.port();
        try (var client = new Client(port)) {
            client.send(head("/v1/traces", "Content-Length: " + TRACE.length, "Expect: 100-continue"));
            assertThat(client.receive().status()).isEqualTo(100);

            var shutdown = receiver.shutdown(Duration.ofSeconds(20)).toCompletableFuture();
            await().until(() -> refusesConnections(port));
            client.send(TRACE);

            assertThat(client.receive().status()).isEqualTo(200);
            assertThat(client.isClosedByServer()).isTrue();
            shutdown.get(20, TimeUnit.SECONDS);
        }
    }

    private static boolean refusesConnections(int port) throws IOException {
        try (var ignored = new Socket(InetAddress.getLoopbackAddress(), port)) {
            return false;
        } catch (ConnectException e) {
            return true;
        }
    }

    private static OtlpReceiver receiver(OtlpReceiverConfig.Builder config) {
        return cleanup.receiver(OtlpReceiver.builder()
                .config(config.protocol(OtlpProtocol.HTTP_PROTOBUF).ephemeralPort().build())
                .route(TRACES, Consumers.accepting())
                .build()
                .start());
    }

    private static byte[] head(String path, String... headers) {
        return ("POST " + path + " HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-protobuf\r\n"
                + String.join("\r\n", headers) + "\r\n\r\n").getBytes(US_ASCII);
    }

    private static byte[] concat(byte[]... parts) {
        var all = new ByteArrayOutputStream();
        for (var part : parts) {
            all.writeBytes(part);
        }
        return all.toByteArray();
    }

    private record Response(int status, Map<String, String> headers, byte[] body) {}

    private static final class Client implements AutoCloseable {

        private final Socket socket;
        private final DataInputStream in;

        Client(int port) throws IOException {
            socket = new Socket(InetAddress.getLoopbackAddress(), port);
            socket.setSoTimeout(10_000);
            in = new DataInputStream(socket.getInputStream());
        }

        void send(byte[] bytes) throws IOException {
            socket.getOutputStream().write(bytes);
        }

        Response receive() throws IOException {
            var status = Integer.parseInt(line().split(" ")[1]);
            var headers = new HashMap<String, String>();
            for (var line = line(); !line.isEmpty(); line = line()) {
                var colon = line.indexOf(':');
                headers.put(line.substring(0, colon).toLowerCase(Locale.ROOT), line.substring(colon + 1).strip());
            }
            var body = in.readNBytes(Integer.parseInt(headers.getOrDefault("content-length", "0")));
            return new Response(status, headers, body);
        }

        private String line() throws IOException {
            var line = new StringBuilder();
            for (var next = in.readByte(); next != '\n'; next = in.readByte()) {
                line.append((char) next);
            }
            return line.toString().strip();
        }

        boolean isClosedByServer() throws IOException {
            return in.read() == -1;
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
