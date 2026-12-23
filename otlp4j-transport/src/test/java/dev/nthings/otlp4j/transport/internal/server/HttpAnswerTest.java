package dev.nthings.otlp4j.transport.internal.server;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import dev.nthings.otlp4j.transport.internal.server.ExportEndpoint.Reply;
import java.time.Duration;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

@DisplayName("HTTP answers")
class HttpAnswerTest {

    private static final Provenance PROV =
            new Provenance(new ComponentId("otlp", "in"), ComponentKind.EXPORTER, SignalDescriptor.PROFILES);

    static Stream<Arguments> rejections() {
        return Stream.of(
                Arguments.of("retryable", DeliveryResult.retryable("backpressure", PROV), 503),
                Arguments.of("permanent",
                        DeliveryResult.permanentFrom("decode", new IllegalStateException("broken"), PROV), 500),
                Arguments.of("the sender's fault", DeliveryResult.permanentFrom("decode",
                        new UndecodablePayloadException("bad", new IllegalArgumentException()), PROV), 400));
    }

    @DisplayName("the status of a rejected payload says whether to retry and whom to blame")
    @ParameterizedTest(name = "{0}")
    @MethodSource("rejections")
    void status(String name, DeliveryResult.Rejected rejection, int status) {
        assertThat(HttpAnswer.of(new Reply.Refused(rejection)).status().code()).isEqualTo(status);
    }

    @DisplayName("Retry-After is in whole seconds, never less than the hint")
    @ParameterizedTest
    @CsvSource({"50, 1", "1500, 2", "30000, 30"})
    void retryAfter(long hintMillis, String seconds) {
        var answer = HttpAnswer.of(new Reply.AtCapacity(Duration.ofMillis(hintMillis)));

        assertThat(answer.response(WireEncoding.PROTOBUF, true).headers().get("Retry-After")).isEqualTo(seconds);
    }

    @DisplayName("without a hint there is no Retry-After")
    @Test
    void noRetryAfter() {
        var answer = HttpAnswer.of(new Reply.AtCapacity(null));

        assertThat(answer.response(WireEncoding.PROTOBUF, true).headers().contains("Retry-After")).isFalse();
    }
}
