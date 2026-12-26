package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.RequestMapper.METRICS;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.ExponentialHistogramPoint;
import dev.nthings.otlp4j.model.HistogramPoint;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.SummaryPoint;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

@DisplayName("MetricsMapper round-trips")
class MetricsMapperRoundTripTest {

    private static NumberPoint longPoint() {
        return NumberPoint.builder()
                .attributes(Attributes.builder().put("k", 1L).build())
                .startEpochNanos(1_000L)
                .epochNanos(2_000L)
                .longValue(125L)
                .build();
    }

    private static NumberPoint doublePoint() {
        return NumberPoint.builder()
                .startEpochNanos(1_000L)
                .epochNanos(2_000L)
                .doubleValue(0.73)
                .build();
    }

    private static HistogramPoint histogramPoint(boolean optionalsPresent) {
        var builder = HistogramPoint.builder()
                .startEpochNanos(1_000L)
                .epochNanos(2_000L)
                .count(10L)
                .bucketCounts(List.of(2L, 3L, 5L))
                .explicitBounds(List.of(1.0, 10.0));
        return optionalsPresent ? builder.sum(123.4).min(0.5).max(99.9).build() : builder.build();
    }

    private static ExponentialHistogramPoint exponentialPoint(boolean optionalsPresent) {
        var builder = ExponentialHistogramPoint.builder()
                .startEpochNanos(1_000L)
                .epochNanos(2_000L)
                .count(5L)
                .scale(2)
                .zeroCount(1L)
                .positive(new ExponentialHistogramPoint.Buckets(0, List.of(1L, 2L, 1L)));
        return optionalsPresent ? builder.sum(5.5).min(0.0).max(1.5).build() : builder.build();
    }

    static Stream<Metric> everyMetricDataKind() {
        return Stream.of(
                Metric.builder()
                        .name("gauge.long")
                        .data(new Metric.Gauge(List.of(longPoint())))
                        .build(),
                Metric.builder()
                        .name("gauge.double")
                        .data(new Metric.Gauge(List.of(doublePoint())))
                        .build(),
                Metric.builder()
                        .name("sum")
                        .data(new Metric.Sum(
                                List.of(longPoint(), doublePoint()),
                                Metric.AggregationTemporality.CUMULATIVE,
                                true))
                        .build(),
                Metric.builder()
                        .name("histogram.optionals-present")
                        .data(new Metric.Histogram(
                                List.of(histogramPoint(true)),
                                Metric.AggregationTemporality.CUMULATIVE))
                        .build(),
                Metric.builder()
                        .name("histogram.optionals-absent")
                        .data(new Metric.Histogram(
                                List.of(histogramPoint(false)),
                                Metric.AggregationTemporality.DELTA))
                        .build(),
                Metric.builder()
                        .name("exp.histogram.optionals-present")
                        .data(new Metric.ExponentialHistogram(
                                List.of(exponentialPoint(true)),
                                Metric.AggregationTemporality.CUMULATIVE))
                        .build(),
                Metric.builder()
                        .name("exp.histogram.optionals-absent")
                        .data(new Metric.ExponentialHistogram(
                                List.of(exponentialPoint(false)),
                                Metric.AggregationTemporality.DELTA))
                        .build(),
                Metric.builder()
                        .name("summary")
                        .data(new Metric.Summary(List.of(new SummaryPoint(
                                Attributes.empty(),
                                1_000L,
                                2_000L,
                                100L,
                                543.2,
                                List.of(
                                        new SummaryPoint.Quantile(0.5, 10.0),
                                        new SummaryPoint.Quantile(0.99, 99.0)),
                                0))))
                        .build());
    }

    @DisplayName("Every Metric.Data kind round-trips through MetricsMapper")
    @ParameterizedTest
    @MethodSource("everyMetricDataKind")
    void roundTripsEveryMetricDataKind(Metric metric) {
        var sent = Fixtures.metricsData(metric);
        assertThat(METRICS.toDomain(METRICS.toProto(sent)))
                .as("toDomain(toProto(x)) must equal x for every Metric.Data kind")
                .isEqualTo(sent);
    }

    @DisplayName("NumberPoint with unset value oneof round-trips without one")
    @Test
    void roundTripsANumberPointWithNoValue() {
        var point = NumberPoint.builder()
                .startEpochNanos(1_000L)
                .epochNanos(2_000L)
                .build();
        var sent = Fixtures.metricsData(Metric.builder()
                .name("gauge.no-value")
                .data(new Metric.Gauge(List.of(point)))
                .build());

        var roundTripped = METRICS.toDomain(METRICS.toProto(sent));

        assertThat(roundTripped)
                .as("a NumberPoint with an unset value oneof must round-trip without one")
                .isEqualTo(sent);
    }
}
