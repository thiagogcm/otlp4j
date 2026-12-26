package dev.nthings.otlp4j.components.sampling;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("A request taken apart by the tail sampler")
class ArrivalTest {

    private static final String SCHEMA = "https://example.test/schema";

    @DisplayName("equal strings of its spans, scopes and resources are held once")
    @Test
    void equalStringsAreHeldOnce() {
        var arrival = Arrival.of(ConsumeContext.defaults(), new TracesData(List.of(
                group("checkout", SCHEMA, span("1".repeat(32))), group("checkout", SCHEMA, span("2".repeat(32))))));

        assertThat(arrival.fragments()).hasSize(2);
        var first = arrival.fragments().getFirst().spans().resourceSpans().getFirst();
        var second = arrival.fragments().getLast().spans().resourceSpans().getFirst();
        assertThat(second.resource()).isEqualTo(first.resource());
        assertThat(second.resource().attributes().getString("service.name"))
                .isSameAs(first.resource().attributes().getString("service.name"));
        assertThat(second.schemaUrl()).isSameAs(first.schemaUrl());
        var scope = first.scopeSpans().getFirst();
        assertThat(second.scopeSpans().getFirst().scope().attributes().getString("library.language"))
                .isSameAs(scope.scope().attributes().getString("library.language"));
        assertThat(scope.schemaUrl()).isSameAs(first.schemaUrl());
    }

    @DisplayName("the attributes of a scope and the schema URLs count towards its size")
    @Test
    void whatDescribesAGroupIsCounted() {
        var span = span("1".repeat(32));
        var plain = Arrival.of(ConsumeContext.defaults(), new TracesData(List.of(group("a", "", span)))).bytes();

        var withLongSchema = Arrival.of(ConsumeContext.defaults(),
                new TracesData(List.of(group("a", "s".repeat(10_000), span)))).bytes();
        var withLongScope = Arrival.of(ConsumeContext.defaults(), new TracesData(List.of(new TracesData.ResourceSpans(
                Resource.ofService("a"), "", List.of(new TracesData.ScopeSpans(
                        InstrumentationScope.of("lib").withAttribute("build", "b".repeat(10_000)), "",
                        List.of(span))))))).bytes();

        assertThat(withLongSchema - plain).isGreaterThan(10_000);
        assertThat(withLongScope - plain).isGreaterThan(9_000);
    }

    @DisplayName("an attribute of bytes counts with its length")
    @Test
    void bytesAreCounted() {
        var empty = span("1".repeat(32), new byte[0]);
        var full = span("1".repeat(32), new byte[5_000]);

        assertThat(bytes(full) - bytes(empty)).isEqualTo(5_000);
    }

    private static long bytes(Span span) {
        return Arrival.of(ConsumeContext.defaults(), Fixtures.traceData(span)).bytes();
    }

    private static Span span(String traceId) {
        return Fixtures.span("GET /cart", Span.Kind.SERVER).toBuilder().traceId(traceId).build();
    }

    private static Span span(String traceId, byte[] blob) {
        return span(traceId).toBuilder()
                .attributes(Attributes.builder().put("blob", AttributeValue.of(blob)).build()).build();
    }

    /// Equal arguments give equal groups whose strings are not the same objects, as decoding does.
    private static TracesData.ResourceSpans group(String service, String schema, Span span) {
        return new TracesData.ResourceSpans(Resource.ofService(copy(service)), copy(schema), List.of(
                new TracesData.ScopeSpans(
                        new InstrumentationScope("lib", "1", Attributes.of("library.language", copy("java")), 0),
                        copy(schema), List.of(span))));
    }

    private static String copy(String string) {
        return new String(string.toCharArray());
    }
}
