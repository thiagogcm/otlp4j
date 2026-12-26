package dev.nthings.otlp4j.transport.internal.client;

import static org.assertj.core.api.Assertions.assertThat;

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
import org.junit.jupiter.params.provider.ValueSource;

/// Which wait applies when the server asks for one in an unusual way. The exporter tests of the conformance module show
/// which statuses are retried.
@DisplayName("RetryRules")
class RetryRulesTest {

    @DisplayName("RESOURCE_EXHAUSTED with RetryInfo is retried, even when the policy ignores the wait")
    @Test
    void resourceExhaustedWithRetryInfo() {
        var trailers = GrpcPushback.trailers(Duration.ofSeconds(2));

        assertThat(RetryRules.grpc(Status.RESOURCE_EXHAUSTED, trailers, false)).isEqualTo(Decision.RETRY);
    }

    @DisplayName("a pushback that asks for no wait or cannot be read leaves the wait to the backoff")
    @ParameterizedTest
    @ValueSource(strings = {"0", "soon"})
    void unusablePushback(String value) {
        var trailers = new Metadata();
        trailers.put(Metadata.Key.of("grpc-retry-pushback-ms", Metadata.ASCII_STRING_MARSHALLER), value);

        assertThat(RetryRules.grpc(Status.UNAVAILABLE, trailers, true)).isEqualTo(Decision.RETRY);
    }

    @DisplayName("status details that cannot be read leave the wait to the backoff")
    @Test
    void unreadableStatusDetails() {
        var trailers = new Metadata();
        trailers.put(Metadata.Key.of("grpc-status-details-bin", Metadata.BINARY_BYTE_MARSHALLER),
                new byte[] {0x0a, 0x7f, 0x01});

        assertThat(RetryRules.grpc(Status.UNAVAILABLE, trailers, true)).isEqualTo(Decision.RETRY);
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

    @DisplayName("a Retry-After of centuries can be counted in nanoseconds, as a receiver does that passes it on")
    @ParameterizedTest
    @ValueSource(strings = {"99999999999", "9223372036854775807"})
    void endlessRetryAfter(String value) {
        assertThat(RetryRules.http(503, value, true).serverWait().toNanos()).isPositive();
    }
}
