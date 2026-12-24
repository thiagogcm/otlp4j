package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.conformance.WireSignal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.conformance.FakeBackend.Answer;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import io.grpc.CallOptions;
import io.grpc.Metadata;
import io.grpc.Status;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/// A gateway passes on a request that is too large for the memory that Netty pools. Netty frees such memory at once,
/// in a way that a native image may lack.
@Timeout(60)
class LargeRequestTest {

    private static final int PADDING = 8 * 1024 * 1024;

    @RegisterExtension
    static final Gateways GATEWAYS = new Gateways();

    @Test
    @DisplayName("HTTP: a request of 8 MiB reaches the destination")
    void http() {
        try (var backend = FakeBackend.start(OtlpProtocol.HTTP, Answer.ACCEPTED);
                var client = new HttpWireClient(gatewayTo(backend, OtlpProtocol.HTTP), ClientTls.PLAINTEXT)) {
            var request = client.post(TRACES, HttpWireClient.PROTOBUF, TRACES.request(PADDING));

            assertThat(client.send(request).statusCode()).isEqualTo(200);
            assertThat(backend.attempts()).isOne();
        }
    }

    @Test
    @DisplayName("gRPC: a request of 8 MiB reaches the destination")
    void grpc() {
        try (var backend = FakeBackend.start(OtlpProtocol.GRPC, Answer.ACCEPTED);
                var client = new GrpcWireClient(gatewayTo(backend, OtlpProtocol.GRPC), ClientTls.PLAINTEXT)) {
            var answer = client.export(TRACES, TRACES.request(PADDING), new Metadata(), CallOptions.DEFAULT);

            assertThat(answer.code()).isEqualTo(Status.Code.OK);
            assertThat(backend.attempts()).isOne();
        }
    }

    private static int gatewayTo(FakeBackend backend, OtlpProtocol protocol) {
        return GATEWAYS.start(OtlpReceiver.of(protocol), backend.destination().withoutQueue());
    }
}
