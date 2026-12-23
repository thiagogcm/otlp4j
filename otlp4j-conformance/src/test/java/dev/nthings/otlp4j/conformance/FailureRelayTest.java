package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.conformance.WireSignal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.conformance.FakeBackend.GrpcAnswer;
import dev.nthings.otlp4j.conformance.FakeBackend.HttpAnswer;
import dev.nthings.otlp4j.transport.OtlpExporterFactory;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import io.grpc.Status;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/// What a gateway without a queue tells the sender when its own destination fails.
@Timeout(60)
class FailureRelayTest {

    @RegisterExtension
    static final Gateways GATEWAYS = new Gateways();

    @Test
    @DisplayName("HTTP: a 503 and its Retry-After reach the sender")
    void httpUnavailable() {
        try (var backend = FakeBackend.start(HttpAnswer.of(503, "Retry-After", "7"))) {
            var response = sendOverHttp(backend);

            assertThat(response.statusCode()).isEqualTo(503);
            assertThat(response.headers().firstValue("Retry-After")).hasValue("7");
        }
    }

    @Test
    @DisplayName("HTTP: a refused connection is a 503, so the sender retries")
    void httpConnectionRefused() {
        var stopped = FakeBackend.start(HttpAnswer.of(200));
        stopped.close();

        assertThat(sendOverHttp(stopped).statusCode()).isEqualTo(503);
    }

    @Test
    @DisplayName("HTTP: a 400 is a 500, so the sender does not retry")
    void httpPermanent() {
        try (var backend = FakeBackend.start(HttpAnswer.of(400))) {
            assertThat(sendOverHttp(backend).statusCode()).isEqualTo(500);
        }
    }

    @Test
    @DisplayName("gRPC: UNAVAILABLE and its pushback reach the sender")
    void grpcUnavailable() {
        var pushback = GrpcWireClient.metadata("grpc-retry-pushback-ms", "250");
        try (var backend = FakeBackend.start(GrpcAnswer.of(Status.UNAVAILABLE, pushback))) {
            var answer = sendOverGrpc(backend);

            assertThat(answer.code()).isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(answer.pushback()).isEqualTo("250");
        }
    }

    @Test
    @DisplayName("gRPC: a refused connection is UNAVAILABLE, so the sender retries")
    void grpcConnectionRefused() {
        var stopped = FakeBackend.start(GrpcAnswer.of(Status.OK));
        stopped.close();

        assertThat(sendOverGrpc(stopped).code()).isEqualTo(Status.Code.UNAVAILABLE);
    }

    @Test
    @DisplayName("gRPC: a permanent status is INTERNAL, so the sender does not retry")
    void grpcPermanent() {
        try (var backend = FakeBackend.start(GrpcAnswer.of(Status.INVALID_ARGUMENT))) {
            assertThat(sendOverGrpc(backend).code()).isEqualTo(Status.Code.INTERNAL);
        }
    }

    @Test
    @DisplayName("gRPC: a negative pushback is INTERNAL, so the sender does not retry")
    void grpcNegativePushback() {
        var pushback = GrpcWireClient.metadata("grpc-retry-pushback-ms", "-1");
        try (var backend = FakeBackend.start(GrpcAnswer.of(Status.UNAVAILABLE, pushback))) {
            assertThat(sendOverGrpc(backend).code()).isEqualTo(Status.Code.INTERNAL);
        }
    }

    private static HttpResponse<byte[]> sendOverHttp(FakeBackend backend) {
        try (var client = new HttpWireClient(gatewayTo(backend, OtlpProtocol.HTTP), ClientTls.PLAINTEXT)) {
            return client.export(TRACES);
        }
    }

    private static GrpcWireClient.Answer sendOverGrpc(FakeBackend backend) {
        try (var client = new GrpcWireClient(gatewayTo(backend, OtlpProtocol.GRPC), ClientTls.PLAINTEXT)) {
            return client.export(TRACES);
        }
    }

    private static int gatewayTo(FakeBackend backend, OtlpProtocol protocol) {
        return GATEWAYS.start(OtlpReceiverConfig.builder().protocol(protocol),
                new OtlpExporterFactory(), backend.destination().noQueue().build());
    }
}
