package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.RequestMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("CommonMapper edge cases")
class CommonMapperEdgeCaseTest {

    @DisplayName("Span flags at max unsigned 32-bit value round-trip exactly")
    @Test
    void spanFlagsAtMaxUnsignedIntRoundTrip() {
        var sent = Fixtures.span("op", Span.Kind.INTERNAL).toBuilder().flags(0xFFFFFFFF).build();

        var received = TRACES.toDomain(TRACES.toProto(Fixtures.traceData(sent))).spans().getFirst();

        assertThat(received.flags()).isEqualTo(0xFFFFFFFF);
    }
}
