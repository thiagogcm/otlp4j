package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.OptionalDouble;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Reject malformed identifiers and inconsistent histograms, and isolate source collections.
@DisplayName("Model construction validation")
class ConstructionValidationTest {

    @DisplayName("Span rejects ids of the wrong length or with non-hex characters at construction")
    @Test
    void spanRejectsMalformedIdentifiers() {
        assertThatThrownBy(() -> Span.builder().traceId("abc").build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("traceId");
        assertThatThrownBy(() -> Span.builder().spanId("def").build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("spanId");
        // 32 chars but not all hex.
        assertThatThrownBy(() -> Span.builder().traceId("zz020304050607080910111213141516").build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("traceId");
    }

    @DisplayName("Span and Span.Link reject flags outside the unsigned 32-bit range at construction")
    @Test
    void spanFlagsRejectedOutsideUnsignedIntRange() {
        assertThatThrownBy(() -> Span.builder().flags(0x1_0000_0001L).build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("flags");
        assertThatThrownBy(() -> Span.builder().flags(-1L).build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("flags");
        // The maximum unsigned 32-bit value is accepted.
        assertThat(Span.builder().flags(0xFFFFFFFFL).build().flags()).isEqualTo(0xFFFFFFFFL);
    }

    @DisplayName("Metric point records reject flags outside the unsigned 32-bit range at construction")
    @Test
    void metricPointFlagsRejectedOutsideUnsignedIntRange() {
        assertThatThrownBy(() -> new NumberPoint(Attributes.empty(), 0L, 0L, null, 0x1_0000_0001L, List.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("flags");
        assertThatThrownBy(() -> new HistogramPoint(
                Attributes.empty(), 0L, 0L, 0L, OptionalDouble.empty(), List.of(), List.of(),
                OptionalDouble.empty(), OptionalDouble.empty(), -1L, List.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("flags");
        assertThatThrownBy(() -> new ExponentialHistogramPoint(
                Attributes.empty(), 0L, 0L, 0L, OptionalDouble.empty(), 0, 0L,
                ExponentialHistogramPoint.Buckets.EMPTY, ExponentialHistogramPoint.Buckets.EMPTY,
                OptionalDouble.empty(), OptionalDouble.empty(), 0.0, 0x1_0000_0001L, List.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("flags");
        assertThatThrownBy(() -> new SummaryPoint(Attributes.empty(), 0L, 0L, 0L, 0.0, List.of(), -1L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("flags");
        // Maximum unsigned 32-bit value is accepted.
        assertThat(new NumberPoint(Attributes.empty(), 0L, 0L, null, 0xFFFFFFFFL, List.of()).flags())
                .isEqualTo(0xFFFFFFFFL);
    }

    @DisplayName("Span.Link and LogRecord validate their identifiers at construction")
    @Test
    void linkAndLogRecordValidateIdentifiers() {
        assertThatThrownBy(() ->
                new Span.Link("tooshort", "0102030405060708", "", Attributes.empty(), 0, 0L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("traceId");
        assertThatThrownBy(() -> LogRecord.builder().spanId("nothex-garbage!!").build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("spanId");
    }

    @DisplayName("Exemplar validates its identifiers at construction")
    @Test
    void exemplarValidatesIdentifiers() {
        assertThatThrownBy(() -> new Exemplar(
                        Attributes.empty(), 5_000L, null, "not-hex", ""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("spanId");
        assertThatThrownBy(() -> new Exemplar(
                        Attributes.empty(), 5_000L, null, "", "not-hex"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("traceId");
    }

    @DisplayName("HistogramPoint accepts a valid off-by-one and a both-empty point")
    @Test
    void histogramInvariantAccepted() {
        assertThat(HistogramPoint.builder()
                        .addBucketCount(1L)
                        .addBucketCount(2L)
                        .addBucketCount(3L)
                        .addExplicitBound(0.5)
                        .addExplicitBound(5.0)
                        .build()
                        .bucketCounts())
                .hasSize(3);

        // A count/sum-only point leaves both lists empty.
        assertThat(HistogramPoint.builder().count(4L).sum(8.0).build().bucketCounts()).isEmpty();
    }

    @DisplayName("HistogramPoint rejects a mismatched bucket/bound pair from builder and constructor")
    @Test
    void histogramInvariantViolated() {
        // 2 buckets with 2 bounds breaks the "buckets == bounds + 1" rule.
        assertThatThrownBy(() -> HistogramPoint.builder()
                        .addBucketCount(1L)
                        .addBucketCount(2L)
                        .addExplicitBound(0.5)
                        .addExplicitBound(5.0)
                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("2")
                .hasMessageContaining("1");

        assertThatThrownBy(() -> new HistogramPoint(
                        Attributes.empty(),
                        0L,
                        0L,
                        0L,
                        OptionalDouble.empty(),
                        List.of(1L, 2L),
                        List.of(0.5, 5.0),
                        OptionalDouble.empty(),
                        OptionalDouble.empty(),
                        0L,
                        List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("ArrayValue and KeyValueListValue copy via their canonical constructors")
    @Test
    void attributeValueCollectionsAreCopiedAtConstruction() {
        var listSource = new ArrayList<AttributeValue>(List.of(AttributeValue.of("a")));
        var array = new AttributeValue.ArrayValue(listSource);
        listSource.add(AttributeValue.of("late"));
        assertThat(array.values()).hasSize(1);
        assertThatThrownBy(() -> array.values().add(AttributeValue.of("x")))
                .isInstanceOf(UnsupportedOperationException.class);

        var mapSource = new LinkedHashMap<String, AttributeValue>();
        mapSource.put("k", AttributeValue.of("v"));
        var map = new AttributeValue.KeyValueListValue(mapSource);
        mapSource.put("late", AttributeValue.of("v2"));
        assertThat(map.values()).hasSize(1);
        assertThatThrownBy(() -> map.values().clear())
                .isInstanceOf(UnsupportedOperationException.class);
    }
}
