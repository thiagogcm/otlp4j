package dev.nthings.otlp4j.core.signal;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// A replacement payload recomputes what it derives from its data.
class PayloadTest {

    @Test
    @DisplayName("a payload is typed and replacements recompute derived values")
    void typedPayload() {
        var first = new TracesData(List.of());
        var second = TracesData.of(
                Resource.of(Attributes.builder().put("service.name", "checkout").build()),
                InstrumentationScope.of("replacement"),
                List.of(Span.builder().name("pay").build(), Span.builder().name("ship").build()));
        Payload<TracesData> payload = Payload.of(SignalDescriptor.TRACES, first);

        var replacement = payload.withData(second);
        assertThat(replacement.data().spans()).extracting(Span::name).containsExactly("pay", "ship");
        assertThat(replacement.itemCount()).isEqualTo(2);
        assertThat(replacement.routingMetadata().resources())
                .extracting(resource -> resource.getString("service.name"))
                .containsExactly("checkout");
        assertThat(payload.itemCount()).isZero();
        assertThat(payload.routingMetadata().resources()).isEmpty();
    }
}
