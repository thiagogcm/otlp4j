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

    @DisplayName("that are missing or all zeros are none, but not those with zeros in one half")
    @Test
    void none() {
        assertThat(Stream.of("", "0".repeat(32)).map(TraceId::of)).containsOnly(TraceId.NONE);
        assertThat(Stream.of("", "0".repeat(32)).map(ProfileId::of)).containsOnly(ProfileId.NONE);
        assertThat(Stream.of("", "0".repeat(16)).map(SpanId::of)).containsOnly(SpanId.NONE);
        assertThat(new TraceId(1, 0)).matches(id -> !id.isEmpty());
        assertThat(new TraceId(0, 1)).matches(id -> !id.isEmpty());
    }

    @DisplayName("of another length or with other characters are refused")
    @ParameterizedTest
    @ValueSource(strings = {"0102030405060708090a0b0c0d0e0f1", "0102030405060708090a0b0c0d0e0f1g",
            "g102030405060708", "0102030405060708090a0b0c0d0e0f1011"})
    void malformed(String text) {
        assertThatIllegalArgumentException().isThrownBy(() -> TraceId.of(text));
        assertThatIllegalArgumentException().isThrownBy(() -> ProfileId.of(text));
        assertThatIllegalArgumentException().isThrownBy(() -> SpanId.of(text));
    }
}
