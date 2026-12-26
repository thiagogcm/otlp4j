package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("Ids")
class IdsTest {

    @DisplayName("are read from hexadecimal digits in either case and shown in lower case")
    @Test
    void digits() {
        assertThat(TraceId.of("F102030405060708090A0B0C0D0E0F10"))
                .isEqualTo(new TraceId(0xf102030405060708L, 0x090a0b0c0d0e0f10L))
                .hasToString("f102030405060708090a0b0c0d0e0f10");
        assertThat(ProfileId.of("00000000000000000000000000000001"))
                .isEqualTo(new ProfileId(0, 1))
                .hasToString("00000000000000000000000000000001");
        assertThat(SpanId.of("00f067AA0ba902b7"))
                .isEqualTo(new SpanId(0x00f067aa0ba902b7L))
                .hasToString("00f067aa0ba902b7");
    }

    @DisplayName("that are missing or all zeros are none, which shows as nothing")
    @Test
    void none() {
        assertThat(Stream.of("", "0".repeat(32)).map(TraceId::of)).containsOnly(TraceId.NONE);
        assertThat(Stream.of("", "0".repeat(32)).map(ProfileId::of)).containsOnly(ProfileId.NONE);
        assertThat(Stream.of("", "0".repeat(16)).map(SpanId::of)).containsOnly(SpanId.NONE);
        assertThat(TraceId.NONE).matches(TraceId::isEmpty).hasToString("");
        assertThat(ProfileId.NONE).matches(ProfileId::isEmpty).hasToString("");
        assertThat(SpanId.NONE).matches(SpanId::isEmpty).hasToString("");
        assertThat(new TraceId(1, 0)).matches(id -> !id.isEmpty());
        assertThat(new TraceId(0, 1)).matches(id -> !id.isEmpty());
    }

    @DisplayName("of another length or with other characters are refused")
    @ParameterizedTest
    @ValueSource(strings = {"abc", "0102030405060708090a0b0c0d0e0f1", "0102030405060708090a0b0c0d0e0f1g",
            "g102030405060708", "0102030405060708090a0b0c0d0e0f1011", "+102030405060708"})
    void malformed(String text) {
        assertThatIllegalArgumentException().isThrownBy(() -> TraceId.of(text)).withMessageContaining("traceId");
        assertThatIllegalArgumentException().isThrownBy(() -> ProfileId.of(text)).withMessageContaining("profileId");
        assertThatIllegalArgumentException().isThrownBy(() -> SpanId.of(text)).withMessageContaining("spanId");
    }

    @DisplayName("sort as their digits do")
    @Test
    void order() {
        assertThat(Stream.of("f0", "0f", "00", "80", "7f").map(byte0 -> TraceId.of(byte0 + "1".repeat(30))).sorted())
                .extracting(TraceId::toString)
                .isSorted();
        assertThat(Stream.of(new TraceId(1, -1), new TraceId(1, 1), new TraceId(0, 5)).sorted())
                .containsExactly(new TraceId(0, 5), new TraceId(1, 1), new TraceId(1, -1));
        assertThat(Stream.of(new SpanId(-1), new SpanId(1)).sorted()).containsExactly(new SpanId(1), new SpanId(-1));
    }
}
