package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Builders and LogRecord.Severity")
class BuildersAndSeverityTest {

    @DisplayName("Span.builder events(List) replaces while addEvent appends")
    @Test
    void spanBuilderEventsListReplacesWhileAddEventAppends() {
        var first = new Span.Event(1L, "first", Attributes.empty(), 0);
        var second = new Span.Event(2L, "second", Attributes.empty(), 0);
        var third = new Span.Event(3L, "third", Attributes.empty(), 0);

        var span = Span.builder()
                .addEvent(first)
                .events(List.of(second))
                .addEvent(third)
                .build();

        assertThat(span.events())
                .as("events(List) replaces the accumulated events, addEvent appends")
                .containsExactly(second, third);
    }

    @DisplayName("Span.builder links(List) replaces while addLink appends")
    @Test
    void spanBuilderLinksListReplacesWhileAddLinkAppends() {
        var first = new Span.Link(
                TraceId.of("0102030405060708090a0b0c0d0e0f10"), SpanId.of("0102030405060708"), "", Attributes.empty(), 0, 0);
        var second = new Span.Link(
                TraceId.of("1112131415161718191a1b1c1d1e1f20"), SpanId.of("1112131415161718"), "", Attributes.empty(), 0, 0);
        var third = new Span.Link(
                TraceId.of("2122232425262728292a2b2c2d2e2f30"), SpanId.of("2122232425262728"), "", Attributes.empty(), 0, 0);

        var span = Span.builder()
                .addLink(first)
                .links(List.of(second))
                .addLink(third)
                .build();

        assertThat(span.links()).containsExactly(second, third);
    }

    @DisplayName("Severity.fromNumber falls back to UNSPECIFIED out of range")
    @Test
    void severityFromNumberFallsBackToUnspecifiedForOutOfRangeNumbers() {
        assertThat(LogRecord.Severity.fromNumber(-1)).isEqualTo(LogRecord.Severity.UNSPECIFIED);
        assertThat(LogRecord.Severity.fromNumber(25)).isEqualTo(LogRecord.Severity.UNSPECIFIED);
        assertThat(LogRecord.Severity.fromNumber(Integer.MAX_VALUE))
                .isEqualTo(LogRecord.Severity.UNSPECIFIED);
    }
}
