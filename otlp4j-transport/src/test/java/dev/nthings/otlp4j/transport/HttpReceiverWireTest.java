package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.PROFILES;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.google.rpc.Status;
import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.proto.profiles.v1development.Profile;
import io.opentelemetry.proto.profiles.v1development.ResourceProfiles;
import io.opentelemetry.proto.profiles.v1development.Sample;
import io.opentelemetry.proto.profiles.v1development.ScopeProfiles;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/// What the OTLP/HTTP receiver answers, and how it treats the connection, seen from a plain socket.
@Timeout(60)
@DisplayName("OTLP/HTTP receiver")
class HttpReceiverWireTest {

    private static final byte[] TRACE = ExportRequests.bytes(Payload.of(
            SignalDescriptor.TRACES, Fixtures.traceData(Fixtures.span("op", Span.Kind.SERVER)))).toByteArray();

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

            var accepted = client.receive();
            assertThat(accepted.status()).isEqualTo(200);
            assertThat(accepted.headers()).containsEntry("content-type", "application/x-protobuf");
            assertThat(client.receive().status()).isEqualTo(404);
            assertThat(client.receive().status()).isEqualTo(400);
            assertThat(client.receive().status()).isEqualTo(200);
        }
    }

    @DisplayName("a JSON request reaches the consumer as the same telemetry")
    @Test
    void jsonRequest() throws Exception {
        var received = new AtomicReference<TracesData>();
        var port = receiver(OtlpReceiverConfig.builder(), TRACES, Consumers.record(TRACES, received)).port();
        var body = """
                {"resourceSpans": [{
                  "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
                  "scopeSpans": [{
                    "scope": {"name": "browser"},
                    "spans": [{
                      "traceId": "5B8EFFF798038103D269B633813FC60C",
                      "spanId": "EEE19B7EC3C1B174",
                      "name": "café",
                      "kind": 3,
                      "startTimeUnixNano": "1544712660000000000",
                      "endTimeUnixNano": 1544712661000000000,
                      "attributes": [{"key": "retries", "value": {"intValue": "2"}}]
                    }]
                  }]
                }]}
                """.getBytes(UTF_8);
        try (var client = new Client(port)) {
            client.send(concat(
                    typedHead("/v1/traces", "application/json; charset=utf-8", "Content-Length: " + body.length),
                    body));

            assertThat(client.receive().status()).isEqualTo(200);
        }
        var resource = received.get().resourceSpans().getFirst();
        assertThat(resource.resource()).isEqualTo(Fixtures.checkoutResource());
        assertThat(resource.scopeSpans().getFirst().spans()).containsExactly(
                Span.builder()
                        .traceId("5b8efff798038103d269b633813fc60c")
                        .spanId("eee19b7ec3c1b174")
                        .name("café")
                        .kind(Span.Kind.CLIENT)
                        .startEpochNanos(1_544_712_660_000_000_000L)
                        .endEpochNanos(1_544_712_661_000_000_000L)
                        .attributes(Attributes.builder().put("retries", 2L).build())
                        .build());
    }

    @DisplayName("a request in JSON that is refused before it is decoded gets the reason in JSON")
    @Test
    void jsonErrors() throws Exception {
        try (var client = new Client(receiver(OtlpReceiverConfig.builder().maxInboundMessageSizeBytes(8)).port())) {
            client.send(concat(
                    typedHead("/v1/unknown", "application/json", "Content-Length: 2"), "{}".getBytes(US_ASCII),
                    typedHead("/v1/traces", "application/json", "Content-Length: 9"), new byte[9]));

            for (var status : new int[] {404, 413}) {
                var refused = client.receive();
                assertThat(refused.status()).isEqualTo(status);
                assertThat(refused.headers()).containsEntry("content-type", "application/json");
                assertThat(new String(refused.body(), UTF_8)).startsWith("{\"code\":").contains("\"message\":\"");
            }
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

            var shutdown = Background.run(() -> receiver.shutdown(Duration.ofSeconds(20)));
            await().until(() -> refusesConnections(port));
            client.send(TRACE);

            assertThat(client.receive().status()).isEqualTo(200);
            assertThat(client.isClosedByServer()).isTrue();
            shutdown.get(20, TimeUnit.SECONDS);
        }
    }

    @DisplayName("a gzip body that inflates past the limit is refused with 413, and one that is no gzip with 400")
    @Test
    void gzipBodies() throws Exception {
        try (var client = new Client(receiver(OtlpReceiverConfig.builder().maxInboundMessageSizeBytes(64)).port())) {
            var zeros = gzip(new byte[10_000]);
            client.send(concat(head("/v1/traces", "Content-Encoding: gzip", "Content-Length: " + zeros.length), zeros));
            assertThat(client.receive().status()).isEqualTo(413);

            client.send(concat(
                    head("/v1/traces", "Content-Encoding: gzip", "Content-Length: 3"), new byte[] {1, 2, 3}));
            assertThat(client.receive().status()).isEqualTo(400);
        }
    }

    @DisplayName("a request over the admission limit gets 429, without Retry-After when none is configured")
    @Test
    void atCapacityWithoutHint() throws Exception {
        var entered = new CountDownLatch(1);
        var gate = new CompletableFuture<DeliveryResult>();
        var port = receiver(OtlpReceiverConfig.builder().maxInFlightRequests(1),
                TRACES, Consumers.gated(entered::countDown, gate)).port();
        var request = concat(head("/v1/traces", "Content-Length: " + TRACE.length), TRACE);
        try (var first = new Client(port); var second = new Client(port)) {
            first.send(request);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

            second.send(request);
            var refused = second.receive();
            assertThat(refused.status()).isEqualTo(429);
            assertThat(refused.headers()).doesNotContainKey("retry-after");

            gate.complete(DeliveryResult.accepted(Consumers.PROV));
            assertThat(first.receive().status()).isEqualTo(200);
        }
    }

    @DisplayName("a profiles version this receiver cannot read is refused before the body is decoded")
    @Test
    void unreadableProfilesVersion() throws Exception {
        var port = receiver(OtlpReceiverConfig.builder(), PROFILES, Consumers.accepting()).port();
        try (var client = new Client(port)) {
            client.send(concat(
                    head("/v1development/profiles", "OTLP-Profiles-Development-Version: 2", "Content-Length: 2"),
                    new byte[] {0x0a, 0x7f}));

            var refused = client.receive();
            assertThat(refused.status()).isEqualTo(400);
            assertThat(Status.parseFrom(refused.body()).getMessage()).contains("otlp-profiles-development-version");
        }
    }

    @DisplayName("a dangling dictionary reference is the sender's error")
    @Test
    void danglingReference() throws Exception {
        var port = receiver(OtlpReceiverConfig.builder(), PROFILES,
                Consumers.record(PROFILES, new AtomicReference<>())).port();
        var body = danglingProfilesRequest().toByteArray();
        try (var client = new Client(port)) {
            client.send(concat(head("/v1development/profiles", "Content-Length: " + body.length), body));

            assertThat(client.receive().status()).isEqualTo(400);
        }
    }

    /// A well-formed request whose only sample refers to a stack its dictionary does not have.
    static ExportProfilesServiceRequest danglingProfilesRequest() {
        return ExportProfilesServiceRequest.newBuilder()
                .addResourceProfiles(ResourceProfiles.newBuilder().addScopeProfiles(ScopeProfiles.newBuilder()
                        .addProfiles(Profile.newBuilder()
                                .addSamples(Sample.newBuilder().setStackIndex(9).addValues(1L)))))
                .build();
    }

    private static byte[] gzip(byte[] body) throws IOException {
        var out = new ByteArrayOutputStream();
        try (var gzip = new GZIPOutputStream(out)) {
            gzip.write(body);
        }
        return out.toByteArray();
    }

    private static boolean refusesConnections(int port) throws IOException {
        try (var ignored = new Socket(InetAddress.getLoopbackAddress(), port)) {
            return false;
        } catch (ConnectException e) {
            return true;
        }
    }

    private static OtlpReceiver receiver(OtlpReceiverConfig.Builder config) {
        return receiver(config, TRACES, Consumers.accepting());
    }

    private static <T> OtlpReceiver receiver(
            OtlpReceiverConfig.Builder config, SignalDescriptor<T> signal, SignalConsumer<T> consumer) {
        return cleanup.receiver(OtlpReceiver.builder()
                .config(config.protocol(OtlpProtocol.HTTP).ephemeralPort().build())
                .route(signal, consumer)
                .build()
                .start());
    }

    private static byte[] head(String path, String... headers) {
        return typedHead(path, "application/x-protobuf", headers);
    }

    private static byte[] typedHead(String path, String contentType, String... headers) {
        return ("POST " + path + " HTTP/1.1\r\nHost: localhost\r\nContent-Type: " + contentType + "\r\n"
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
