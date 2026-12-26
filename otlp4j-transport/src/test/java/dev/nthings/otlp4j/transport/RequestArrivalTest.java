package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import dev.nthings.otlp4j.transport.internal.protocol.GrpcMethods;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor.Marshaller;
import io.grpc.MethodDescriptor.MethodType;
import io.grpc.Status;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.Socket;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// A receiver counts the bytes of a request from the first one that arrives.
@Timeout(60)
@DisplayName("a request that is still arriving")
class RequestArrivalTest {

    private static final int LIMIT = 64 * 1024;
    private static final int MOST = 60 * 1024;

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    private final RecordingGatewayMetrics metrics = new RecordingGatewayMetrics();

    @DisplayName("takes room from the others until its client gives up")
    @ParameterizedTest
    @EnumSource
    void takesRoom(OtlpProtocol protocol) throws Exception {
        var port = serve(protocol);
        var client = cleanup.client(Loopback.exporter(protocol, port).open());
        var traces = Fixtures.traceData(Fixtures.span("n".repeat(8 * 1024), Span.Kind.SERVER));
        try (var upload = upload(protocol, port)) {
            upload.send(MOST);
            await().until(() -> bytesInFlight() == MOST);

            assertThat(client.export(traces)).isInstanceOfSatisfying(Rejected.class, refused -> {
                assertThat(refused.isRetryable()).isTrue();
                assertThat(refused.message()).contains("at capacity");
            });
        }
        await().until(() -> bytesInFlight() == 0);
        assertThat(client.export(traces)).isInstanceOf(DeliveryResult.Accepted.class);
    }

    @DisplayName("is refused as soon as it finds no more room")
    @ParameterizedTest
    @EnumSource
    void isRefusedBeforeItsEnd(OtlpProtocol protocol) throws Exception {
        var port = serve(protocol);
        try (var first = upload(protocol, port); var second = upload(protocol, port)) {
            first.send(MOST);
            await().until(() -> bytesInFlight() == MOST);

            second.send(8 * 1024);

            assertThat(second.refusal()).isEqualTo(protocol == OtlpProtocol.GRPC ? "UNAVAILABLE" : "429");
            assertThat(bytesInFlight()).isEqualTo(MOST);
            assertThat(metrics.counterValue("otlp4j.receiver.admission.rejected")).isEqualTo(1);
        }
    }

    private int serve(OtlpProtocol protocol) {
        return cleanup.server(Loopback.receiver(protocol).withMaxInFlightBytes(LIMIT).open(
                ComponentContext.of("otlp").withMetrics(metrics),
                SignalConsumers.of(TRACES, Consumers.accepting()))).port();
    }

    private long bytesInFlight() {
        return metrics.gaugeValue("otlp4j.receiver.admission.in_flight.bytes");
    }

    private static Upload upload(OtlpProtocol protocol, int port) throws IOException {
        return protocol == OtlpProtocol.GRPC ? new GrpcUpload(port) : new HttpUpload(port);
    }

    /// A request that never ends.
    private interface Upload extends AutoCloseable {

        void send(int bytes) throws IOException;

        /// The status that ends the request.
        String refusal() throws Exception;

        @Override
        void close() throws IOException;
    }

    private static final class HttpUpload implements Upload {

        private final Socket socket;

        HttpUpload(int port) throws IOException {
            socket = new Socket(InetAddress.getLoopbackAddress(), port);
            socket.getOutputStream().write(("POST /v1/traces HTTP/1.1\r\nHost: localhost\r\n"
                    + "Content-Type: application/x-protobuf\r\nContent-Length: 1000000\r\n\r\n").getBytes(US_ASCII));
        }

        @Override
        public void send(int bytes) throws IOException {
            socket.getOutputStream().write(new byte[bytes]);
        }

        @Override
        public String refusal() throws IOException {
            var answer = new BufferedReader(new InputStreamReader(socket.getInputStream(), US_ASCII));
            return answer.readLine().split(" ")[1];
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    /// A call whose client does not half-close it. grpc-java then keeps the message from the server's handler.
    private static final class GrpcUpload implements Upload {

        private static final Marshaller<byte[]> BYTES = new Marshaller<>() {
            @Override
            public InputStream stream(byte[] message) {
                return new ByteArrayInputStream(message);
            }

            @Override
            public byte[] parse(InputStream message) {
                return new byte[0];
            }
        };

        private final CompletableFuture<Status> closed = new CompletableFuture<>();
        private final ManagedChannel channel;
        private final ClientCall<byte[], byte[]> call;

        GrpcUpload(int port) {
            channel = Grpc.newChannelBuilderForAddress("localhost", port, InsecureChannelCredentials.create()).build();
            var method = GrpcMethods.export(TRACES, BYTES, BYTES).toBuilder()
                    .setType(MethodType.CLIENT_STREAMING).build();
            call = channel.newCall(method, CallOptions.DEFAULT);
            call.start(new ClientCall.Listener<>() {
                @Override
                public void onClose(Status status, Metadata trailers) {
                    closed.complete(status);
                }
            }, new Metadata());
        }

        @Override
        public void send(int bytes) {
            call.sendMessage(new byte[bytes]);
        }

        @Override
        public String refusal() throws Exception {
            return closed.get(10, TimeUnit.SECONDS).getCode().name();
        }

        @Override
        public void close() {
            call.cancel("the test is over", null);
            channel.shutdownNow();
        }
    }
}
