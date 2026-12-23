package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.RequestMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.Locale;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("CommonMapper edge cases")
class CommonMapperEdgeCaseTest {

    @DisplayName("Uppercase hex id lowercases through hex(), not a string-identity round-trip")
    @Test
    void uppercaseHexIdIsNotAnIdentityRoundTrip() {
        var upper = "ABCDEF0123456789ABCDEF0123456789";
        var bytes = CommonMapper.bytes(upper);

        assertThat(CommonMapper.hex(bytes))
                .as("hex() always lowercases, so an uppercase id is not a string-identity round-trip")
                .isEqualTo(upper.toLowerCase(Locale.ROOT))
                .isNotEqualTo(upper);
    }

    @DisplayName("Span flags at max unsigned 32-bit value round-trip exactly")
    @Test
    void spanFlagsAtMaxUnsignedIntRoundTrip() {
        var sent = Fixtures.span("op", Span.Kind.INTERNAL).toBuilder().flags(0xFFFFFFFFL).build();

        var received = TRACES.toDomain(TRACES.toProto(Fixtures.traceData(sent))).spans().getFirst();

        assertThat(received.flags()).isEqualTo(0xFFFFFFFFL);
    }
}
