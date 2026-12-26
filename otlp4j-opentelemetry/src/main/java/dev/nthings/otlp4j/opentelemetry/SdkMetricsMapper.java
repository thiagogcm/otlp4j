package dev.nthings.otlp4j.opentelemetry;

import static dev.nthings.otlp4j.opentelemetry.SdkContexts.spanId;
import static dev.nthings.otlp4j.opentelemetry.SdkContexts.traceId;
import static dev.nthings.otlp4j.opentelemetry.SdkValues.attributesOf;
import static dev.nthings.otlp4j.opentelemetry.SdkValues.mapped;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Exemplar;
import dev.nthings.otlp4j.model.ExponentialHistogramPoint;
import dev.nthings.otlp4j.model.HistogramPoint;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.SummaryPoint;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.Data;
import io.opentelemetry.sdk.metrics.data.DoubleExemplarData;
import io.opentelemetry.sdk.metrics.data.DoublePointData;
import io.opentelemetry.sdk.metrics.data.ExemplarData;
import io.opentelemetry.sdk.metrics.data.ExponentialHistogramBuckets;
import io.opentelemetry.sdk.metrics.data.ExponentialHistogramPointData;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.metrics.data.LongExemplarData;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.data.PointData;
import io.opentelemetry.sdk.metrics.data.SummaryPointData;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;

final class SdkMetricsMapper {

    private SdkMetricsMapper() {}

    static MetricsData map(Collection<MetricData> metrics) {
        return new MetricsData(SdkGroups.of(
                metrics, MetricData::getResource, MetricData::getInstrumentationScopeInfo, SdkMetricsMapper::metric,
                MetricsData.ScopeMetrics::new, MetricsData.ResourceMetrics::new));
    }

    private static Metric metric(MetricData metric) {
        return new Metric(
                metric.getName(), metric.getDescription(), metric.getUnit(), data(metric), Attributes.empty());
    }

    private static Metric.Data data(MetricData metric) {
        return switch (metric.getType()) {
            case LONG_GAUGE -> new Metric.Gauge(points(metric.getLongGaugeData(), SdkMetricsMapper::number));
            case DOUBLE_GAUGE -> new Metric.Gauge(points(metric.getDoubleGaugeData(), SdkMetricsMapper::number));
            case LONG_SUM -> {
                var sum = metric.getLongSumData();
                yield new Metric.Sum(
                        points(sum, SdkMetricsMapper::number),
                        temporality(sum.getAggregationTemporality()),
                        sum.isMonotonic());
            }
            case DOUBLE_SUM -> {
                var sum = metric.getDoubleSumData();
                yield new Metric.Sum(
                        points(sum, SdkMetricsMapper::number),
                        temporality(sum.getAggregationTemporality()),
                        sum.isMonotonic());
            }
            case HISTOGRAM -> {
                var histogram = metric.getHistogramData();
                yield new Metric.Histogram(
                        points(histogram, SdkMetricsMapper::histogram),
                        temporality(histogram.getAggregationTemporality()));
            }
            case EXPONENTIAL_HISTOGRAM -> {
                var histogram = metric.getExponentialHistogramData();
                yield new Metric.ExponentialHistogram(
                        points(histogram, SdkMetricsMapper::exponentialHistogram),
                        temporality(histogram.getAggregationTemporality()));
            }
            case SUMMARY -> new Metric.Summary(points(metric.getSummaryData(), SdkMetricsMapper::summary));
        };
    }

    private static <S extends PointData, P> List<P> points(Data<S> data, Function<S, P> point) {
        return data.getPoints().stream().map(point).toList();
    }

    private static NumberPoint number(LongPointData point) {
        return number((PointData) point).longValue(point.getValue()).build();
    }

    private static NumberPoint number(DoublePointData point) {
        return number((PointData) point).doubleValue(point.getValue()).build();
    }

    private static NumberPoint.Builder number(PointData point) {
        return NumberPoint.builder()
                .attributes(attributesOf(point.getAttributes()))
                .startEpochNanos(point.getStartEpochNanos())
                .epochNanos(point.getEpochNanos())
                .exemplars(exemplars(point));
    }

    private static HistogramPoint histogram(HistogramPointData point) {
        var builder = HistogramPoint.builder()
                .attributes(attributesOf(point.getAttributes()))
                .startEpochNanos(point.getStartEpochNanos())
                .epochNanos(point.getEpochNanos())
                .count(point.getCount())
                .sum(point.getSum())
                .bucketCounts(point.getCounts())
                .explicitBounds(point.getBoundaries())
                .exemplars(exemplars(point));
        if (point.hasMin()) {
            builder.min(point.getMin());
        }
        if (point.hasMax()) {
            builder.max(point.getMax());
        }
        return builder.build();
    }

    private static ExponentialHistogramPoint exponentialHistogram(ExponentialHistogramPointData point) {
        var builder = ExponentialHistogramPoint.builder()
                .attributes(attributesOf(point.getAttributes()))
                .startEpochNanos(point.getStartEpochNanos())
                .epochNanos(point.getEpochNanos())
                .count(point.getCount())
                .sum(point.getSum())
                .scale(point.getScale())
                .zeroCount(point.getZeroCount())
                .positive(buckets(point.getPositiveBuckets()))
                .negative(buckets(point.getNegativeBuckets()))
                .exemplars(exemplars(point));
        if (point.hasMin()) {
            builder.min(point.getMin());
        }
        if (point.hasMax()) {
            builder.max(point.getMax());
        }
        return builder.build();
    }

    private static ExponentialHistogramPoint.Buckets buckets(ExponentialHistogramBuckets buckets) {
        return new ExponentialHistogramPoint.Buckets(buckets.getOffset(), buckets.getBucketCounts());
    }

    private static SummaryPoint summary(SummaryPointData point) {
        return SummaryPoint.of(
                attributesOf(point.getAttributes()),
                point.getStartEpochNanos(),
                point.getEpochNanos(),
                point.getCount(),
                point.getSum(),
                point.getValues().stream()
                        .map(value -> new SummaryPoint.Quantile(value.getQuantile(), value.getValue()))
                        .toList());
    }

    private static List<Exemplar> exemplars(PointData point) {
        return mapped(point.getExemplars(), SdkMetricsMapper::exemplar);
    }

    private static Exemplar exemplar(ExemplarData exemplar) {
        var context = exemplar.getSpanContext();
        var builder = Exemplar.builder()
                .filteredAttributes(attributesOf(exemplar.getFilteredAttributes()))
                .epochNanos(exemplar.getEpochNanos())
                .spanId(spanId(context))
                .traceId(traceId(context));
        return switch (exemplar) {
            case LongExemplarData number -> builder.longValue(number.getValue()).build();
            case DoubleExemplarData number -> builder.doubleValue(number.getValue()).build();
            default -> throw new IllegalArgumentException(
                    "Unsupported OpenTelemetry exemplar type: " + exemplar.getClass().getName());
        };
    }

    private static Metric.AggregationTemporality temporality(AggregationTemporality temporality) {
        return switch (temporality) {
            case DELTA -> Metric.AggregationTemporality.DELTA;
            case CUMULATIVE -> Metric.AggregationTemporality.CUMULATIVE;
        };
    }
}
