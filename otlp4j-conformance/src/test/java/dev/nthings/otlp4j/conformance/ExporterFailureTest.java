package dev.nthings.otlp4j.conformance;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.Any;
import com.google.rpc.RetryInfo;
import dev.nthings.otlp4j.conformance.FakeBackend.Answer;
import dev.nthings.otlp4j.conformance.FakeBackend.GrpcAnswer;
import dev.nthings.otlp4j.conformance.FakeBackend.HttpAnswer;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import io.grpc.Metadata;
import io.grpc.Status;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/// What an exporter reports when its destination refuses, fails, or does not answer.
@Timeout(60)
class ExporterFailureTest {

    private static final RetryPolicy IGNORING_HINTS = new RetryPolicy(1, BackoffPolicy.defaults(), false);

    @ParameterizedTest
    @ValueSource(ints = {408, 429, 502, 503, 504})
    @DisplayName("an HTTP status that OTLP says to retry is a retryable rejection")
    void httpRetryableStatus(int status) throws InterruptedException {
        var rejected = rejected(export(HttpAnswer.of(status)));

        assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(rejected.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
        assertThat(rejected.message()).contains("HTTP " + status);
    }

    @ParameterizedTest
    @ValueSource(ints = {400, 401, 403, 404, 413, 500, 501, 301})
    @DisplayName("any other HTTP status but 2xx is a permanent rejection")
    void httpPermanentStatus(int status) throws InterruptedException {
        var rejected = rejected(export(HttpAnswer.of(status)));

        assertThat(rejected.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(rejected.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
        assertThat(rejected.retryAfter()).isNull();
    }

    @Test
    @DisplayName("the wait of a Retry-After header is passed on, unless the policy ignores it")
    void httpRetryAfter() throws InterruptedException {
        var answer = HttpAnswer.of(503, "Retry-After", "7");

        assertThat(rejected(export(answer)).retryAfter()).isEqualTo(Duration.ofSeconds(7));
        assertThat(rejected(export(answer, config -> config.retryPolicy(IGNORING_HINTS))).retryAfter()).isNull();
    }

    @Test
    @DisplayName("a rejection keeps the message of the status that the server sends")
    void httpRejectionMessage() throws InterruptedException {
        var status = com.google.rpc.Status.newBuilder().setCode(3).setMessage("bad span").build();
        var answer = HttpAnswer.of(400, status.toByteArray(), "Content-Type", HttpWireClient.PROTOBUF);

        assertThat(rejected(export(answer)).message()).contains("HTTP 400", "bad span");
    }

    @Test
    @DisplayName("a 2xx is accepted without a body, or with one that does not claim to be protobuf")
    void httpSuccessWithoutAnOtlpResponse() throws InterruptedException {
        var body = "<html>ok</html>".getBytes(StandardCharsets.UTF_8);

        assertThat(export(HttpAnswer.of(200, "Content-Type", HttpWireClient.PROTOBUF)))
                .isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(export(HttpAnswer.of(200, body, "Content-Type", "text/html")))
                .isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(export(HttpAnswer.of(200, body))).isInstanceOf(DeliveryResult.Accepted.class);
    }

    @Test
    @DisplayName("a 2xx that cannot be read is permanent, because a retry would repeat data that was accepted")
    void httpUnreadableSuccess() throws InterruptedException {
        var malformed = HttpAnswer.of(
                200, new byte[] {(byte) 0xFF, (byte) 0xFF, 0x01}, "Content-Type", HttpWireClient.PROTOBUF);
        var tooLong = HttpAnswer.of(200, new byte[256], "Content-Type", HttpWireClient.PROTOBUF);

        assertPermanentDownstream(export(malformed));
        assertPermanentDownstream(export(tooLong, config -> config.maxResponseBytes(16)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("the wait of a gRPC pushback is passed on, unless the policy ignores it")
    void grpcPushback(boolean afterHeaders) throws InterruptedException {
        var answer = grpc(Status.UNAVAILABLE, pushback(250), afterHeaders);

        var rejected = rejected(export(answer));
        assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(rejected.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
        assertThat(rejected.retryAfter()).isEqualTo(Duration.ofMillis(250));
        assertThat(rejected(export(answer, config -> config.retryPolicy(IGNORING_HINTS))).retryAfter()).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("a negative pushback is permanent, even when the policy ignores the waits of the server")
    void grpcNegativePushback(boolean afterHeaders) throws InterruptedException {
        var answer = grpc(Status.UNAVAILABLE, pushback(-1), afterHeaders);

        assertPermanentDownstream(export(answer));
        assertPermanentDownstream(export(answer, config -> config.retryPolicy(IGNORING_HINTS)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @DisplayName("RESOURCE_EXHAUSTED is retryable only with a RetryInfo")
    void grpcResourceExhausted(boolean afterHeaders) throws InterruptedException {
        var rejected = rejected(export(grpc(Status.RESOURCE_EXHAUSTED, retryInfo(2), afterHeaders)));
        assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(rejected.retryAfter()).isEqualTo(Duration.ofSeconds(2));

        assertPermanentDownstream(export(grpc(Status.RESOURCE_EXHAUSTED, new Metadata(), afterHeaders)));
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {
            "CANCELLED", "DEADLINE_EXCEEDED", "ABORTED", "OUT_OF_RANGE", "UNAVAILABLE", "DATA_LOSS"})
    @DisplayName("a gRPC status that OTLP says to retry is a retryable rejection")
    void grpcRetryableStatus(Status.Code code) throws InterruptedException {
        assertThat(rejected(export(GrpcAnswer.of(code.toStatus()))).disposition()).isEqualTo(Disposition.RETRYABLE);
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {
            "INVALID_ARGUMENT", "INTERNAL", "UNKNOWN", "UNIMPLEMENTED", "PERMISSION_DENIED", "UNAUTHENTICATED",
            "NOT_FOUND"})
    @DisplayName("any other gRPC status but OK is a permanent rejection")
    void grpcPermanentStatus(Status.Code code) throws InterruptedException {
        assertPermanentDownstream(export(GrpcAnswer.of(code.toStatus())));
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a request that is too long is permanent, is not the destination's doing, and is not sent")
    void oversizedRequest(OtlpProtocol protocol) throws InterruptedException {
        try (var backend = FakeBackend.start(protocol, Answer.ACCEPTED)) {
            var rejected = rejected(export(backend.destination().maxRequestBytes(8)));

            assertThat(rejected.disposition()).isEqualTo(Disposition.PERMANENT);
            assertThat(rejected.reason()).isNotEqualTo(DeliveryReason.DOWNSTREAM);
            assertThat(rejected.message()).contains("maxRequestBytes");
            assertThat(backend.attempts()).isZero();
        }
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a supplied header that is not valid is permanent and not the destination's doing")
    void invalidSuppliedHeader(OtlpProtocol protocol) throws InterruptedException {
        try (var backend = FakeBackend.start(protocol, Answer.ACCEPTED)) {
            var rejected = rejected(export(backend.destination().headers(() -> Map.of("bad header", "x"))));

            assertThat(rejected.disposition()).isEqualTo(Disposition.PERMANENT);
            assertThat(rejected.reason()).isNotEqualTo(DeliveryReason.DOWNSTREAM);
        }
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a refused connection is a retryable rejection")
    void connectionRefused(OtlpProtocol protocol) throws InterruptedException {
        var stopped = FakeBackend.start(protocol, Answer.ACCEPTED);
        stopped.close();

        var rejected = rejected(export(stopped.destination()));

        assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(rejected.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("an export without an answer in time is a retryable timeout")
    void timeout(OtlpProtocol protocol) throws InterruptedException {
        try (var backend = FakeBackend.start(protocol, Answer.NONE)) {
            var rejected = rejected(export(backend.destination().timeout(Duration.ofMillis(300))));

            assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
            assertThat(rejected.reason()).isEqualTo(DeliveryReason.TIMEOUT);
        }
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("an export after the shutdown is a retryable rejection and not an exception")
    void exportAfterShutdown(OtlpProtocol protocol) throws Exception {
        try (var backend = FakeBackend.start(protocol, Answer.ACCEPTED);
                var exporter = OtlpExporter.builder().config(backend.destination().build()).build().start()) {
            exporter.shutdown(Duration.ofSeconds(2));

            var rejected = rejected(export(exporter));

            assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
            assertThat(rejected.reason()).isEqualTo(DeliveryReason.SHUTDOWN);
        }
    }

    private static DeliveryResult export(HttpAnswer answer) throws InterruptedException {
        return export(answer, config -> config);
    }

    private static DeliveryResult export(HttpAnswer answer, UnaryOperator<OtlpExporterConfig.Builder> settings) throws InterruptedException {
        try (var backend = FakeBackend.start(answer)) {
            return export(settings.apply(backend.destination()));
        }
    }

    private static DeliveryResult export(GrpcAnswer answer) throws InterruptedException {
        return export(answer, config -> config);
    }

    private static DeliveryResult export(GrpcAnswer answer, UnaryOperator<OtlpExporterConfig.Builder> settings) throws InterruptedException {
        try (var backend = FakeBackend.start(answer)) {
            return export(settings.apply(backend.destination()));
        }
    }

    private static DeliveryResult export(OtlpExporterConfig.Builder config) throws InterruptedException {
        try (var exporter = OtlpExporter.builder().config(config.build()).build().start()) {
            return export(exporter);
        }
    }

    private static DeliveryResult export(OtlpExporter exporter) throws InterruptedException {
        return exporter.export(SignalDescriptor.TRACES, Fixtures.traceData(Fixtures.span("s", Span.Kind.SERVER)));
    }

    private static DeliveryResult.Rejected rejected(DeliveryResult result) {
        assertThat(result).isInstanceOf(DeliveryResult.Rejected.class);
        return (DeliveryResult.Rejected) result;
    }

    private static void assertPermanentDownstream(DeliveryResult result) {
        assertThat(rejected(result).disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(rejected(result).reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
    }

    private static GrpcAnswer grpc(Status status, Metadata trailers, boolean afterHeaders) {
        var answer = GrpcAnswer.of(status, trailers);
        return afterHeaders ? answer.afterHeaders() : answer;
    }

    private static Metadata pushback(int millis) {
        return GrpcWireClient.metadata("grpc-retry-pushback-ms", Integer.toString(millis));
    }

    private static Metadata retryInfo(int seconds) {
        var retryInfo = RetryInfo.newBuilder()
                .setRetryDelay(com.google.protobuf.Duration.newBuilder().setSeconds(seconds))
                .build();
        var trailers = new Metadata();
        trailers.put(Metadata.Key.of("grpc-status-details-bin", Metadata.BINARY_BYTE_MARSHALLER),
                com.google.rpc.Status.newBuilder().addDetails(Any.pack(retryInfo)).build().toByteArray());
        return trailers;
    }
}
