package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.RequestMapper.METRICS;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Exemplar;
import dev.nthings.otlp4j.model.ExponentialHistogramPoint;
import dev.nthings.otlp4j.model.HistogramPoint;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.NumberType;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("MetricsMapper exemplar round-trips")
class ExemplarRoundTripTest {

    private static final SpanId SPAN_ID = SpanId.of("00f067aa0ba902b7");
    private static final TraceId TRACE_ID = TraceId.of("4bf92f3577b34da6a3ce929d0e0e4736");

    private static Exemplar longExemplar() {
        return Exemplar.builder()
                .filteredAttributes(Attributes.builder().put("filtered", "yes").build())
                .epochNanos(1_500L)
                .longValue(42L)
                .spanId(SPAN_ID)
                .traceId(TRACE_ID)
                .build();
    }

    private static Exemplar doubleExemplar() {
        return Exemplar.builder()
                .epochNanos(1_800L)
                .doubleValue(1.5)
                .build();
    }

    private static Metric gaugeWithExemplars() {
        var point = NumberPoint.builder()
                .attributes(Attributes.builder().put("k", 1L).build())
                .startEpochNanos(1_000L)
                .epochNanos(2_000L)
                .longValue(7L)
                .exemplars(List.of(longExemplar(), doubleExemplar()))
                .build();
        return Metric.builder()
                .name("gauge.exemplars")
                .data(new Metric.Gauge(List.of(point)))
                .build();
    }

    private static Metric histogramWithExemplar() {
        var point = HistogramPoint.builder()
                .startEpochNanos(1_000L)
                .epochNanos(2_000L)
                .count(10L)
                .sum(123.4)
                .bucketCounts(List.of(2L, 3L, 5L))
                .explicitBounds(List.of(1.0, 10.0))
                .min(0.5)
                .max(99.9)
                .exemplars(List.of(longExemplar()))
                .build();
        return Metric.builder()
                .name("histogram.exemplars")
                .data(new Metric.Histogram(
                        List.of(point), Metric.AggregationTemporality.CUMULATIVE))
                .build();
    }

    private static Metric exponentialHistogramWithExemplar() {
        var point = ExponentialHistogramPoint.builder()
                .startEpochNanos(1_000L)
                .epochNanos(2_000L)
                .count(5L)
                .sum(5.5)
                .scale(2)
                .zeroCount(1L)
                .positive(new ExponentialHistogramPoint.Buckets(0, List.of(1L, 2L, 1L)))
                .min(0.0)
                .max(1.5)
                .exemplars(List.of(doubleExemplar()))
                .build();
        return Metric.builder()
                .name("exp.histogram.exemplars")
                .data(new Metric.ExponentialHistogram(
                        List.of(point), Metric.AggregationTemporality.DELTA))
                .build();
    }

    @DisplayName("Exemplars on every point kind round-trip losslessly")
    @Test
    void exemplarsRoundTripLosslessly() {
        var sent = Fixtures.metricsData(
                gaugeWithExemplars(), histogramWithExemplar(), exponentialHistogramWithExemplar());

        var roundTripped = METRICS.toDomain(METRICS.toProto(sent));

        assertThat(roundTripped)
                .as("exemplars must survive toDomain(toProto(x)) on every point kind")
                .isEqualTo(sent);
    }

    @DisplayName("An exemplar without a value round-trips")
    @Test
    void exemplarWithoutAValueRoundTrips() {
        var exemplar = Exemplar.builder()
                .epochNanos(1_700L)
                .build();
        var point = NumberPoint.builder()
                .startEpochNanos(1_000L)
                .epochNanos(2_000L)
                .longValue(1L)
                .exemplars(List.of(exemplar))
                .build();
        var sent = Fixtures.metricsData(Metric.builder()
                .name("gauge.exemplar.without.value")
                .data(new Metric.Gauge(List.of(point)))
                .build());

        var roundTripped = METRICS.toDomain(METRICS.toProto(sent));

        assertThat(roundTripped).isEqualTo(sent);
        assertThat(firstNumberPoint(roundTripped).exemplars().getFirst().type()).isEqualTo(NumberType.NONE);
    }

    private static NumberPoint firstNumberPoint(MetricsData data) {
        var metric = data.resourceMetrics()
                .getFirst()
                .scopeMetrics()
                .getFirst()
                .metrics()
                .getFirst();
        return ((Metric.Gauge) metric.data()).points().getFirst();
    }
}
