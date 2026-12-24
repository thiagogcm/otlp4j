package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.conformance.Gateways.SERVER_TLS;
import static dev.nthings.otlp4j.conformance.Gateways.accept;
import static dev.nthings.otlp4j.conformance.Gateways.answer;
import static dev.nthings.otlp4j.conformance.WireSignal.PROFILES;
import static dev.nthings.otlp4j.conformance.WireSignal.PROFILES_VERSION;
import static dev.nthings.otlp4j.conformance.WireSignal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.transport.ClientAuth;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import io.grpc.CallOptions;
import io.grpc.Metadata;
import io.grpc.Status;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// What a gateway answers over OTLP/gRPC.
@Timeout(60)
class OtlpGrpcConformanceTest {

    @RegisterExtension
    static final Gateways GATEWAYS = new Gateways();

    @ParameterizedTest
    @EnumSource
    void acceptedReturnsOk(WireSignal signal) {
        try (var client = accepting()) {
            var answer = client.export(signal);

            assertThat(answer.code()).isEqualTo(Status.Code.OK);
            assertThat(signal.rejectedItems(answer.response())).isEmpty();
        }
    }

    @ParameterizedTest
    @EnumSource
    void partialReturnsOkWithPartialSuccess(WireSignal signal) {
        try (var client = answering(DeliveryResult.partial(1, "one item rejected"))) {
            var answer = client.export(signal);

            assertThat(answer.code()).isEqualTo(Status.Code.OK);
            assertThat(signal.rejectedItems(answer.response())).hasValue(1);
        }
    }

    @Test
    void retryableRejectionReturnsUnavailableWithoutPushback() {
        try (var client = answering(DeliveryResult.retryable("try again"))) {
            var answer = client.export(TRACES);

            assertThat(answer.code()).isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(answer.pushback()).isNull();
        }
    }

    @Test
    void throttledRejectionReturnsUnavailableWithPushback() {
        try (var client = answering(
                DeliveryResult.throttled(Duration.ofSeconds(3), "slow down"))) {
            var answer = client.export(TRACES);

            assertThat(answer.code()).isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(answer.pushback()).isEqualTo("3000");
        }
    }

    @Test
    void permanentRejectionReturnsInternal() {
        try (var client = answering(DeliveryResult.permanent("bad request"))) {
            assertThat(client.export(TRACES).code()).isEqualTo(Status.Code.INTERNAL);
        }
    }

    /// As in the OpenTelemetry Collector: `INTERNAL` would tell the sender not to retry what may be a passing fault.
    @Test
    void unexpectedExceptionReturnsUnavailable() {
        try (var client = client(receiver(), ClientTls.PLAINTEXT, (_, _) -> {
            throw new IllegalStateException("boom");
        })) {
            assertThat(client.export(TRACES).code()).isEqualTo(Status.Code.UNAVAILABLE);
        }
    }

    @Test
    void admissionRefusalReturnsUnavailableWithPushback() throws InterruptedException {
        var admitted = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        try (var client = client(
                receiver().withMaxInFlightRequests(1).withRetryAfter(Duration.ofSeconds(2)),
                ClientTls.PLAINTEXT,
                (_, _) -> {
                    admitted.countDown();
                    release.join();
                    return DeliveryResult.accepted();
                })) {
            var held = CompletableFuture.supplyAsync(() -> client.export(TRACES), Thread::startVirtualThread);
            admitted.await();

            var refused = client.export(TRACES);
            assertThat(refused.code()).isEqualTo(Status.Code.UNAVAILABLE);
            assertThat(refused.status().getDescription()).contains("receiver at capacity");
            assertThat(refused.pushback()).isEqualTo("2000");

            release.complete(null);
            assertThat(held.join().code()).isEqualTo(Status.Code.OK);
            assertThat(client.export(TRACES).code()).isEqualTo(Status.Code.OK);
        } finally {
            release.complete(null);
        }
    }

    /// 8 MiB of zeros are 8 KiB in gzip. `RESOURCE_EXHAUSTED` tells that the receiver inflated them up to the limit on
    /// one request.
    @Test
    void gzipRequestIsInflatedOnlyAsFarAsThereIsRoom() throws InterruptedException {
        var admitted = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        try (var client = client(
                receiver().withMaxInFlightBytes(64 * 1024).withMaxRequestBytes(4 * 1024 * 1024), ClientTls.PLAINTEXT,
                (_, _) -> {
                    admitted.countDown();
                    release.join();
                    return DeliveryResult.accepted();
                })) {
            var zeros = new byte[8 * 1024 * 1024];
            var gzip = CallOptions.DEFAULT.withCompression("gzip");
            var held = CompletableFuture.supplyAsync(() -> client.export(TRACES), Thread::startVirtualThread);
            admitted.await();

            assertThat(client.export(TRACES, zeros, new Metadata(), gzip).code()).isEqualTo(Status.Code.UNAVAILABLE);

            release.complete(null);
            assertThat(held.join().code()).isEqualTo(Status.Code.OK);
            assertThat(client.export(TRACES, zeros, new Metadata(), gzip).code())
                    .isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
            assertThat(client.export(TRACES).code()).isEqualTo(Status.Code.OK);
        } finally {
            release.complete(null);
        }
    }

    @Test
    void oversizedPayloadReturnsResourceExhausted() {
        try (var client = client(
                receiver().withMaxRequestBytes(1024), ClientTls.PLAINTEXT, accept())) {
            assertThat(client.export(TRACES, TRACES.request(8192), new Metadata(), CallOptions.DEFAULT).code())
                    .isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
        }
    }

    @Test
    void profileWithUnknownStackReturnsInvalidArgument() {
        try (var client = accepting()) {
            var request = WireSignal.profileWithUnknownStack();

            assertThat(client.export(PROFILES, request, new Metadata(), CallOptions.DEFAULT).code())
                    .isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
    }

    @Test
    void gzipRequestReturnsOk() {
        try (var client = accepting()) {
            var gzip = CallOptions.DEFAULT.withCompression("gzip");

            assertThat(client.export(TRACES, TRACES.request(), new Metadata(), gzip).code())
                    .isEqualTo(Status.Code.OK);
        }
    }

    @Test
    void supportedProfilesVersionReturnsOk() {
        assertThat(exportWithProfilesVersion(PROFILES, "1")).isEqualTo(Status.Code.OK);
    }

    @Test
    void unsupportedProfilesVersionReturnsInvalidArgument() {
        assertThat(exportWithProfilesVersion(PROFILES, "2")).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void repeatedProfilesVersionReturnsInvalidArgument() {
        assertThat(exportWithProfilesVersion(PROFILES, "1", "1")).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void profilesVersionMeansNothingToAnotherSignal() {
        assertThat(exportWithProfilesVersion(TRACES, "2")).isEqualTo(Status.Code.OK);
    }

    @Test
    void tlsWithTrustedServerReturnsOk() {
        try (var client = client(receiver().withTls(SERVER_TLS), ClientTls.TRUSTING, accept())) {
            assertThat(client.export(TRACES).code()).isEqualTo(Status.Code.OK);
        }
    }

    @Test
    void tlsWithUntrustedServerFailsTheHandshake() {
        try (var client = client(receiver().withTls(SERVER_TLS), ClientTls.DISTRUSTING, accept())) {
            assertThat(client.export(TRACES).code()).isEqualTo(Status.Code.UNAVAILABLE);
        }
    }

    @Test
    void requiredClientCertificateReturnsOk() {
        var receiver = receiver().withTls(SERVER_TLS).withClientAuth(ClientAuth.REQUIRE);
        try (var client = client(receiver, ClientTls.CERTIFIED, accept())) {
            assertThat(client.export(TRACES).code()).isEqualTo(Status.Code.OK);
        }
    }

    @Test
    void missingClientCertificateFailsTheHandshake() {
        var receiver = receiver().withTls(SERVER_TLS).withClientAuth(ClientAuth.REQUIRE);
        try (var client = client(receiver, ClientTls.TRUSTING, accept())) {
            assertThat(client.export(TRACES).code()).isEqualTo(Status.Code.UNAVAILABLE);
        }
    }

    private static Status.Code exportWithProfilesVersion(WireSignal signal, String... versions) {
        try (var client = accepting()) {
            return client.export(signal, signal.request(),
                    GrpcWireClient.metadata(PROFILES_VERSION, versions), CallOptions.DEFAULT).code();
        }
    }

    /// A client of a gateway that accepts everything.
    private static GrpcWireClient accepting() {
        return client(receiver(), ClientTls.PLAINTEXT, accept());
    }

    /// A client of a gateway that gives every request the same result.
    private static GrpcWireClient answering(DeliveryResult result) {
        return client(receiver(), ClientTls.PLAINTEXT, answer(result));
    }

    private static GrpcWireClient client(
            OtlpReceiver receiver, ClientTls tls, ExporterFactory.Terminal terminal) {
        return new GrpcWireClient(GATEWAYS.start(receiver, terminal), tls);
    }

    private static OtlpReceiver receiver() {
        return OtlpReceiver.grpc();
    }
}
