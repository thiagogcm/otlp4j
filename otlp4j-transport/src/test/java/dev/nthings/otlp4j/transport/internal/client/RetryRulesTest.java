package dev.nthings.otlp4j.transport.internal.client;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.transport.internal.client.RetryRules.Decision;
import dev.nthings.otlp4j.transport.internal.protocol.GrpcPushback;
import io.grpc.Metadata;
import io.grpc.Status;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource.Mode;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/// Which failures are worth a retry and which wait applies. `PolicySemanticsSuite` covers the same rules
/// over a real connection.
@DisplayName("RetryRules")
class RetryRulesTest {

    private static final Duration RETRY_INFO = Duration.ofMillis(1_750);

    private static Metadata pushback(String millis) {
        var trailers = new Metadata();
        trailers.put(GrpcPushback.PUSHBACK_MS, millis);
        return trailers;
    }

    /// Trailers that carry `RETRY_INFO` along with the pushback `millis`.
    private static Metadata retryInfoAnd(String millis) {
        var trailers = GrpcPushback.trailers(RETRY_INFO);
        trailers.discardAll(GrpcPushback.PUSHBACK_MS);
        trailers.put(GrpcPushback.PUSHBACK_MS, millis);
        return trailers;
    }

    @DisplayName("the gRPC statuses the specification calls retryable are retried")
    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = {
            "CANCELLED", "DEADLINE_EXCEEDED", "ABORTED", "OUT_OF_RANGE", "UNAVAILABLE", "DATA_LOSS"})
    void retryableGrpc(Status.Code code) {
        assertThat(RetryRules.grpc(code.toStatus(), new Metadata(), true)).isEqualTo(Decision.RETRY);
    }

    @DisplayName("any other gRPC status is final, RESOURCE_EXHAUSTED without RetryInfo included")
    @ParameterizedTest
    @EnumSource(value = Status.Code.class, mode = Mode.EXCLUDE, names = {
            "OK", "CANCELLED", "DEADLINE_EXCEEDED", "ABORTED", "OUT_OF_RANGE", "UNAVAILABLE", "DATA_LOSS"})
    void permanentGrpc(Status.Code code) {
        assertThat(RetryRules.grpc(code.toStatus(), new Metadata(), true)).isEqualTo(Decision.PERMANENT);
    }

    @DisplayName("RESOURCE_EXHAUSTED with RetryInfo is retried, even when the policy ignores the wait")
    @Test
    void resourceExhaustedWithRetryInfo() {
        var trailers = GrpcPushback.trailers(RETRY_INFO);
        assertThat(RetryRules.grpc(Status.RESOURCE_EXHAUSTED, trailers, true))
                .isEqualTo(new Decision(true, RETRY_INFO));
        assertThat(RetryRules.grpc(Status.RESOURCE_EXHAUSTED, trailers, false)).isEqualTo(Decision.RETRY);
    }

    @DisplayName("RetryInfo wins over a positive pushback, which wins over the backoff")
    @Test
    void grpcHintPrecedence() {
        assertThat(RetryRules.grpc(Status.UNAVAILABLE, retryInfoAnd("250"), true).serverWait())
                .isEqualTo(RETRY_INFO);
        assertThat(RetryRules.grpc(Status.UNAVAILABLE, pushback("250"), true).serverWait())
                .isEqualTo(Duration.ofMillis(250));
    }

    @DisplayName("a negative pushback stops the retries, whatever else the server or the policy says")
    @Test
    void negativePushbackStops() {
        assertThat(RetryRules.grpc(Status.UNAVAILABLE, retryInfoAnd("-1"), true)).isEqualTo(Decision.PERMANENT);
        assertThat(RetryRules.grpc(Status.UNAVAILABLE, pushback("-1"), false)).isEqualTo(Decision.PERMANENT);
    }

    @DisplayName("a pushback that asks for no wait or cannot be read leaves the wait to the backoff")
    @ParameterizedTest
    @ValueSource(strings = {"0", "soon"})
    void unusablePushback(String value) {
        assertThat(RetryRules.grpc(Status.UNAVAILABLE, pushback(value), true)).isEqualTo(Decision.RETRY);
    }

    @DisplayName("status details that cannot be read leave the wait to the backoff")
    @Test
    void unreadableStatusDetails() {
        var trailers = new Metadata();
        trailers.put(GrpcPushback.STATUS_DETAILS, new byte[] {0x0a, 0x7f, 0x01});
        assertThat(RetryRules.grpc(Status.UNAVAILABLE, trailers, true)).isEqualTo(Decision.RETRY);
    }

    @DisplayName("the HTTP statuses that signal overload or a timeout are retried")
    @ParameterizedTest
    @ValueSource(ints = {408, 429, 502, 503, 504})
    void retryableHttp(int code) {
        assertThat(RetryRules.http(code, null, true)).isEqualTo(Decision.RETRY);
        assertThat(RetryRules.http(code, "3", true)).isEqualTo(new Decision(true, Duration.ofSeconds(3)));
        assertThat(RetryRules.http(code, "3", false)).isEqualTo(Decision.RETRY);
    }

    @DisplayName("any other HTTP status is final, Retry-After or not")
    @ParameterizedTest
    @ValueSource(ints = {301, 400, 401, 404, 413, 500, 501})
    void permanentHttp(int code) {
        assertThat(RetryRules.http(code, "3", true)).isEqualTo(Decision.PERMANENT);
    }

    @DisplayName("Retry-After may name the time to come back")
    @Test
    void retryAfterDate() {
        var date = ZonedDateTime.now(ZoneOffset.UTC).plusSeconds(30).format(DateTimeFormatter.RFC_1123_DATE_TIME);
        assertThat(RetryRules.http(503, date, true).serverWait())
                .isBetween(Duration.ofSeconds(20), Duration.ofSeconds(31));
    }

    @DisplayName("a Retry-After that asks for no wait or cannot be read leaves the wait to the backoff")
    @ParameterizedTest
    @ValueSource(strings = {"0", "-4", "soon", "Wed, 21 Oct 2015 07:28:00 GMT"})
    void unusableRetryAfter(String value) {
        assertThat(RetryRules.http(503, value, true)).isEqualTo(Decision.RETRY);
    }

    @DisplayName("the server's wait replaces the backoff, and the result passes it on")
    @Test
    void waitAndResult() {
        var backoff = new BackoffPolicy(Duration.ofMillis(20), 2.0, 0.0, Duration.ofMillis(80));
        var provenance = new Provenance(
                ComponentId.parse("out"), ComponentKind.EXPORTER, SignalDescriptor.TRACES);
        var asked = new Decision(true, Duration.ofSeconds(3));

        assertThat(asked.waitAfter(2, backoff)).isEqualTo(Duration.ofSeconds(3));
        assertThat(Decision.RETRY.waitAfter(2, backoff)).isEqualTo(Duration.ofMillis(40));

        var retryable = (DeliveryResult.Rejected) asked.toResult("busy", null, provenance);
        assertThat(retryable.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(retryable.retryAfter()).isEqualTo(Duration.ofSeconds(3));
        assertThat(retryable.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
        var permanent = (DeliveryResult.Rejected) Decision.PERMANENT.toResult("no", null, provenance);
        assertThat(permanent.disposition()).isEqualTo(Disposition.PERMANENT);
    }
}
