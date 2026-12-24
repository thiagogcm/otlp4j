package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.conformance.Gateways.SERVER_TLS;
import static dev.nthings.otlp4j.conformance.Gateways.accept;
import static dev.nthings.otlp4j.conformance.Gateways.answer;
import static dev.nthings.otlp4j.conformance.HttpWireClient.JSON;
import static dev.nthings.otlp4j.conformance.HttpWireClient.PROTOBUF;
import static dev.nthings.otlp4j.conformance.WireSignal.PROFILES;
import static dev.nthings.otlp4j.conformance.WireSignal.PROFILES_VERSION;
import static dev.nthings.otlp4j.conformance.WireSignal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.transport.ClientAuth;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/// What a gateway answers over OTLP/HTTP.
@Timeout(60)
class OtlpHttpConformanceTest {

    @RegisterExtension
    static final Gateways GATEWAYS = new Gateways();

    @ParameterizedTest
    @EnumSource
    void acceptedReturns200(WireSignal signal) {
        try (var client = accepting()) {
            var response = client.export(signal);

            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(signal.rejectedItems(response.body())).isEmpty();
        }
    }

    @ParameterizedTest
    @EnumSource
    void partialReturns200WithPartialSuccess(WireSignal signal) {
        try (var client = answering(DeliveryResult.partial(1, "one item rejected"))) {
            var response = client.export(signal);

            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(signal.rejectedItems(response.body())).hasValue(1);
        }
    }

    @Test
    void retryableRejectionReturns503WithoutRetryAfter() {
        try (var client = answering(DeliveryResult.retryable("try again"))) {
            var response = client.export(TRACES);

            assertThat(response.statusCode()).isEqualTo(503);
            assertThat(response.headers().firstValue("Retry-After")).isEmpty();
        }
    }

    @Test
    void throttledRejectionReturns503WithRetryAfter() {
        try (var client = answering(
                DeliveryResult.throttled(Duration.ofSeconds(3), "slow down"))) {
            var response = client.export(TRACES);

            assertThat(response.statusCode()).isEqualTo(503);
            assertThat(response.headers().firstValue("Retry-After")).hasValue("3");
        }
    }

    @Test
    void permanentRejectionReturns500() {
        try (var client = answering(DeliveryResult.permanent("bad request"))) {
            assertThat(client.export(TRACES).statusCode()).isEqualTo(500);
        }
    }

    /// As in the OpenTelemetry Collector: a 500 would tell the sender not to retry what may be a passing fault.
    @Test
    void unexpectedExceptionReturns503() {
        try (var client = client(receiver(), ClientTls.PLAINTEXT, (_, _) -> {
            throw new IllegalStateException("boom");
        })) {
            assertThat(client.export(TRACES).statusCode()).isEqualTo(503);
        }
    }

    @Test
    void admissionRefusalReturns429WithRetryAfter() throws InterruptedException {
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
            var held = client.sendAsync(client.post(TRACES, PROTOBUF, TRACES.request()));
            admitted.await();

            var refused = client.export(TRACES);
            assertThat(refused.statusCode()).isEqualTo(429);
            assertThat(refused.headers().firstValue("Retry-After")).hasValue("2");

            release.complete(null);
            assertThat(held.join().statusCode()).isEqualTo(200);
            assertThat(client.export(TRACES).statusCode()).isEqualTo(200);
        } finally {
            release.complete(null);
        }
    }

    /// 8 MiB of zeros are 8 KiB in gzip. `413` tells that the receiver inflated them up to the limit on one request.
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
            var bomb = client.post(TRACES, PROTOBUF, gzip(new byte[8 * 1024 * 1024]))
                    .header("Content-Encoding", "gzip");
            var held = client.sendAsync(client.post(TRACES, PROTOBUF, TRACES.request()));
            admitted.await();

            assertThat(client.send(bomb).statusCode()).isEqualTo(429);

            release.complete(null);
            assertThat(held.join().statusCode()).isEqualTo(200);
            assertThat(client.send(bomb).statusCode()).isEqualTo(413);
            assertThat(client.export(TRACES).statusCode()).isEqualTo(200);
        } finally {
            release.complete(null);
        }
    }

    @Test
    void oversizedPayloadReturns413() {
        try (var client = client(
                receiver().withMaxRequestBytes(1024), ClientTls.PLAINTEXT, accept())) {
            assertThat(client.send(client.post(TRACES, PROTOBUF, TRACES.request(8192))).statusCode())
                    .isEqualTo(413);
        }
    }

    @Test
    void gzipRequestReturns200() {
        try (var client = accepting()) {
            var request = client.post(TRACES, PROTOBUF, gzip(TRACES.request())).header("Content-Encoding", "gzip");

            assertThat(client.send(request).statusCode()).isEqualTo(200);
        }
    }

    @ParameterizedTest
    @EnumSource
    void acceptedJsonReturns200WithJson(WireSignal signal) {
        try (var client = accepting()) {
            var response = client.send(client.post(signal, JSON, utf8("{}")));

            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(json(response)).isEqualTo("{}");
        }
    }

    @ParameterizedTest
    @EnumSource
    void partialJsonReturns200WithPartialSuccess(WireSignal signal) {
        try (var client = answering(DeliveryResult.partial(1, "rejected"))) {
            var response = client.send(client.post(signal, JSON, utf8("{}")));

            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(json(response))
                    .startsWith("{\"partialSuccess\":{")
                    .contains("\"" + signal.rejectedField() + "\":\"1\"", "\"errorMessage\":\"rejected\"");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "{\"resourceSpans\": [",
        "{\"resourceSpans\": [{\"scopeSpans\": [{\"spans\": [{\"traceId\": \"not hexadecimal\"}]}]}]}"
    })
    void malformedJsonReturns400WithJson(String body) {
        try (var client = accepting()) {
            var response = client.send(client.post(TRACES, JSON, utf8(body)));

            assertThat(response.statusCode()).isEqualTo(400);
            assertThat(json(response)).contains("\"code\":3", "\"message\":\"");
        }
    }

    @Test
    void malformedProtobufReturns400() {
        var malformed = new byte[] {(byte) 0x08, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff};
        try (var client = accepting()) {
            assertThat(client.send(client.post(TRACES, PROTOBUF, malformed)).statusCode()).isEqualTo(400);
        }
    }

    @Test
    void profileWithUnknownStackReturns400() {
        try (var client = accepting()) {
            var request = client.post(PROFILES, PROTOBUF, WireSignal.profileWithUnknownStack());

            assertThat(client.send(request).statusCode()).isEqualTo(400);
        }
    }

    @Test
    void unknownContentTypeReturns415() {
        try (var client = accepting()) {
            assertThat(client.send(client.post(TRACES, "text/plain", TRACES.request())).statusCode())
                    .isEqualTo(415);
        }
    }

    @Test
    void missingContentTypeReturns200() {
        try (var client = accepting()) {
            assertThat(client.send(client.post(TRACES, TRACES.request())).statusCode()).isEqualTo(200);
        }
    }

    @Test
    void getMethodReturns405() {
        try (var client = accepting()) {
            assertThat(client.send(client.post(TRACES, TRACES.request()).GET()).statusCode()).isEqualTo(405);
        }
    }

    @Test
    void supportedProfilesVersionReturns200() {
        assertThat(exportWithProfilesVersion(PROFILES, "1")).isEqualTo(200);
    }

    @Test
    void unsupportedProfilesVersionReturns400() {
        assertThat(exportWithProfilesVersion(PROFILES, "2")).isEqualTo(400);
    }

    @Test
    void repeatedProfilesVersionReturns400() {
        assertThat(exportWithProfilesVersion(PROFILES, "1", "1")).isEqualTo(400);
    }

    @Test
    void profilesVersionMeansNothingToAnotherSignal() {
        assertThat(exportWithProfilesVersion(TRACES, "2")).isEqualTo(200);
    }

    @Test
    void tlsWithTrustedServerReturns200() {
        try (var client = client(receiver().withTls(SERVER_TLS), ClientTls.TRUSTING, accept())) {
            assertThat(client.export(TRACES).statusCode()).isEqualTo(200);
        }
    }

    @Test
    void tlsWithUntrustedServerFailsTheHandshake() {
        try (var client = client(receiver().withTls(SERVER_TLS), ClientTls.DISTRUSTING, accept())) {
            assertThatThrownBy(() -> client.export(TRACES)).isInstanceOf(UncheckedIOException.class);
        }
    }

    @Test
    void requiredClientCertificateReturns200() {
        var receiver = receiver().withTls(SERVER_TLS).withClientAuth(ClientAuth.REQUIRE);
        try (var client = client(receiver, ClientTls.CERTIFIED, accept())) {
            assertThat(client.export(TRACES).statusCode()).isEqualTo(200);
        }
    }

    @Test
    void missingClientCertificateFailsTheHandshake() {
        var receiver = receiver().withTls(SERVER_TLS).withClientAuth(ClientAuth.REQUIRE);
        try (var client = client(receiver, ClientTls.TRUSTING, accept())) {
            assertThatThrownBy(() -> client.export(TRACES)).isInstanceOf(UncheckedIOException.class);
        }
    }

    private static int exportWithProfilesVersion(WireSignal signal, String... versions) {
        try (var client = accepting()) {
            var request = client.post(signal, PROTOBUF, signal.request());
            for (var version : versions) {
                request.header(PROFILES_VERSION, version);
            }
            return client.send(request).statusCode();
        }
    }

    /// A client of a gateway that accepts everything.
    private static HttpWireClient accepting() {
        return client(receiver(), ClientTls.PLAINTEXT, accept());
    }

    /// A client of a gateway that gives every request the same result.
    private static HttpWireClient answering(DeliveryResult result) {
        return client(receiver(), ClientTls.PLAINTEXT, answer(result));
    }

    private static HttpWireClient client(
            OtlpReceiver receiver, ClientTls tls, ExporterFactory.Terminal terminal) {
        return new HttpWireClient(GATEWAYS.start(receiver, terminal), tls);
    }

    private static OtlpReceiver receiver() {
        return OtlpReceiver.http();
    }

    /// The JSON of a response, without the whitespace that an encoder is free to add.
    private static String json(HttpResponse<byte[]> response) {
        assertThat(response.headers().firstValue("Content-Type")).hasValue(JSON);
        return new String(response.body(), StandardCharsets.UTF_8).replaceAll("\\s", "");
    }

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] gzip(byte[] body) {
        var compressed = new ByteArrayOutputStream();
        try (var gzip = new GZIPOutputStream(compressed)) {
            gzip.write(body);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return compressed.toByteArray();
    }
}
