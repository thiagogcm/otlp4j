package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalDouble;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Numbers held without boxing")
class NumbersTest {

    @DisplayName("a list of numbers equals any other list of the same numbers")
    @Test
    void listsOfNumbersKeepTheContractOfLists() {
        var longs = LongValues.of(1, -2, Long.MAX_VALUE);
        assertThat(longs).isEqualTo(List.of(1L, -2L, Long.MAX_VALUE))
                .hasSameHashCodeAs(List.of(1L, -2L, Long.MAX_VALUE));
        assertThat(List.of(1L, -2L, Long.MAX_VALUE)).isEqualTo(longs);
        assertThat(longs).isEqualTo(LongValues.copyOf(List.of(1L, -2L, Long.MAX_VALUE))).isNotEqualTo(LongValues.of(1));

        var doubles = DoubleValues.of(0.0, -0.0, Double.NaN);
        assertThat(doubles).isEqualTo(List.of(0.0, -0.0, Double.NaN))
                .hasSameHashCodeAs(List.of(0.0, -0.0, Double.NaN));
        assertThat(doubles).isEqualTo(DoubleValues.of(0.0, -0.0, Double.NaN))
                .isNotEqualTo(DoubleValues.of(0.0, 0.0, Double.NaN));
    }

    @DisplayName("a list of numbers does not change with what it was made of")
    @Test
    void listsOfNumbersAreImmutable() {
        long[] array = {1, 2};
        var fromArray = LongValues.of(array);
        array[0] = 9;
        assertThat(fromArray.getLong(0)).isEqualTo(1);

        var list = new ArrayList<>(List.of(1.5));
        var fromList = DoubleValues.copyOf(list);
        list.set(0, 9.0);
        assertThat(fromList.getDouble(0)).isEqualTo(1.5);
        assertThat(DoubleValues.copyOf(fromList)).isSameAs(fromList);
        assertThatThrownBy(() -> fromList.set(0, 1.0)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> LongValues.copyOf(Arrays.asList(1L, null))).isInstanceOf(NullPointerException.class);
    }

    @DisplayName("a builder collects more or fewer numbers than expected, and starts over after build()")
    @Test
    void buildersGrow() {
        for (var expected : List.of(0, 3, 20, 100)) {
            var builder = LongValues.builder(expected);
            for (var i = 0; i < 20; i++) {
                builder.add(i);
            }
            var built = builder.build();
            assertThat(built).hasSize(20).first().isEqualTo(0L);
            assertThat(built.streamLongs().sum()).isEqualTo(190);
            assertThat(builder.build()).isEmpty();
            builder.add(7);
            assertThat(built.getLong(0)).isZero();
            assertThat(builder.build()).containsExactly(7L);
        }
    }

    @DisplayName("a point reads its value as either type")
    @Test
    void pointsConvertTheirValue() {
        var whole = NumberPoint.of(Attributes.empty(), 1, 7L);
        assertThat(whole.type()).isEqualTo(NumberType.LONG);
        assertThat(whole.longValue()).isEqualTo(7);
        assertThat(whole.doubleValue()).isEqualTo(7.0);

        var fraction = NumberPoint.of(Attributes.empty(), 1, 7.9);
        assertThat(fraction.type()).isEqualTo(NumberType.DOUBLE);
        assertThat(fraction.longValue()).isEqualTo(7);
        assertThat(fraction.doubleValue()).isEqualTo(7.9);
        assertThat(fraction.toString()).contains("value=7.9");

        var none = Exemplar.builder().build();
        assertThat(none.type()).isEqualTo(NumberType.NONE);
        assertThat(none.longValue()).isZero();
        assertThat(none.doubleValue()).isZero();
        assertThat(none.toString()).contains("value=none");
        assertThatThrownBy(() -> new NumberPoint(Attributes.empty(), 0, 0, NumberType.NONE, 1, 0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("an integer and a double of the same bits are different values")
    @Test
    void theTypeIsPartOfTheValue() {
        assertThat(NumberPoint.of(Attributes.empty(), 1, 0L)).isNotEqualTo(NumberPoint.of(Attributes.empty(), 1, 0.0));
    }

    @DisplayName("a sum, minimum or maximum of zero is not a missing one")
    @Test
    void histogramsTellZeroFromMissing() {
        var bare = HistogramPoint.builder().count(1).build();
        var zeros = HistogramPoint.builder().count(1).sum(0).min(0).max(0).build();
        assertThat(bare.sum()).isEmpty();
        assertThat(bare.min()).isEmpty();
        assertThat(bare.max()).isEmpty();
        assertThat(zeros.sum()).isEqualTo(OptionalDouble.of(0));
        assertThat(zeros).isNotEqualTo(bare).isEqualTo(zeros.toBuilder().build())
                .hasSameHashCodeAs(zeros.toBuilder().build());
        assertThat(zeros.toString()).startsWith("HistogramPoint[").contains("sum=OptionalDouble[0.0]");

        var exponential = ExponentialHistogramPoint.builder().min(-1).build();
        assertThat(exponential.sum()).isEmpty();
        assertThat(exponential.min()).isEqualTo(OptionalDouble.of(-1));
        assertThat(exponential).isNotEqualTo(ExponentialHistogramPoint.builder().build());
    }

    @DisplayName("an enum constant is found by its protocol number")
    @Test
    void protocolNumbers() {
        for (var value : LogRecord.Severity.values()) {
            assertThat(LogRecord.Severity.fromNumber(value.number())).isSameAs(value);
        }
        for (var value : Span.Kind.values()) {
            assertThat(Span.Kind.fromNumber(value.number())).isSameAs(value);
        }
        for (var value : Span.Status.Code.values()) {
            assertThat(Span.Status.Code.fromNumber(value.number())).isSameAs(value);
        }
        for (var value : Metric.AggregationTemporality.values()) {
            assertThat(Metric.AggregationTemporality.fromNumber(value.number())).isSameAs(value);
        }
        for (var unknown : List.of(-1, 25, Integer.MAX_VALUE, Integer.MIN_VALUE)) {
            assertThat(LogRecord.Severity.fromNumber(unknown)).isSameAs(LogRecord.Severity.UNSPECIFIED);
            assertThat(Span.Kind.fromNumber(unknown)).isSameAs(Span.Kind.UNSPECIFIED);
            assertThat(Span.Status.Code.fromNumber(unknown)).isSameAs(Span.Status.Code.UNSET);
            assertThat(Metric.AggregationTemporality.fromNumber(unknown))
                    .isSameAs(Metric.AggregationTemporality.UNSPECIFIED);
        }
    }

    @DisplayName("a builder that goes on after build() leaves the record as it was")
    @Test
    void buildersDoNotShareTheirLists() {
        var event = new Span.Event(1, "a", Attributes.empty(), 0);
        var builder = Span.builder().events(List.of(event)).addEvent(event);
        var span = builder.build();
        builder.addEvent(event);
        assertThat(span.events()).hasSize(2);
        assertThat(builder.build().events()).hasSize(3);
    }
}
