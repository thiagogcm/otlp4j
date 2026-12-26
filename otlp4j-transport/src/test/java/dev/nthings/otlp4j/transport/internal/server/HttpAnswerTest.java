package dev.nthings.otlp4j.transport.internal.server;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.internal.server.ExportEndpoint.Reply;
import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@DisplayName("HTTP answers")
class HttpAnswerTest {

    @DisplayName("Retry-After is in whole seconds, never less than the hint")
    @ParameterizedTest
    @CsvSource({"50, 1", "1500, 2", "30000, 30"})
    void retryAfter(long hintMillis, String seconds) {
        var answer = HttpAnswer.of(new Reply.AtCapacity(Duration.ofMillis(hintMillis)));

        assertThat(answer.response(WireEncoding.PROTOBUF, true).headers().get("Retry-After")).isEqualTo(seconds);
    }
}
