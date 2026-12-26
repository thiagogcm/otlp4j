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
import java.util.OptionalDouble;
import java.util.function.Function;

final class SdkMetricsMapper {

    // OTLP fields that the SDK does not expose.
    private static final long NO_FLAGS = 0;
    private static final double NO_ZERO_THRESHOLD = 0;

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
        return number(point, NumberPoint.longValue(point.getValue()));
    }

    private static NumberPoint number(DoublePointData point) {
        return number(point, NumberPoint.doubleValue(point.getValue()));
    }

    private static NumberPoint number(PointData point, NumberPoint.Value value) {
        return new NumberPoint(
                attributesOf(point.getAttributes()),
                point.getStartEpochNanos(),
                point.getEpochNanos(),
                value,
                NO_FLAGS,
                exemplars(point));
    }

    private static HistogramPoint histogram(HistogramPointData point) {
        return new HistogramPoint(
                attributesOf(point.getAttributes()),
                point.getStartEpochNanos(),
                point.getEpochNanos(),
                point.getCount(),
                OptionalDouble.of(point.getSum()),
                point.getCounts(),
                point.getBoundaries(),
                optional(point.hasMin(), point.getMin()),
                optional(point.hasMax(), point.getMax()),
                NO_FLAGS,
                exemplars(point));
    }

    private static ExponentialHistogramPoint exponentialHistogram(ExponentialHistogramPointData point) {
        return new ExponentialHistogramPoint(
                attributesOf(point.getAttributes()),
                point.getStartEpochNanos(),
                point.getEpochNanos(),
                point.getCount(),
                OptionalDouble.of(point.getSum()),
                point.getScale(),
                point.getZeroCount(),
                buckets(point.getPositiveBuckets()),
                buckets(point.getNegativeBuckets()),
                optional(point.hasMin(), point.getMin()),
                optional(point.hasMax(), point.getMax()),
                NO_ZERO_THRESHOLD,
                NO_FLAGS,
                exemplars(point));
    }

    private static ExponentialHistogramPoint.Buckets buckets(ExponentialHistogramBuckets buckets) {
        return new ExponentialHistogramPoint.Buckets(buckets.getOffset(), buckets.getBucketCounts());
    }

    private static SummaryPoint summary(SummaryPointData point) {
        return new SummaryPoint(
                attributesOf(point.getAttributes()),
                point.getStartEpochNanos(),
                point.getEpochNanos(),
                point.getCount(),
                point.getSum(),
                point.getValues().stream()
                        .map(value -> new SummaryPoint.Quantile(value.getQuantile(), value.getValue()))
                        .toList(),
                NO_FLAGS);
    }

    private static List<Exemplar> exemplars(PointData point) {
        return mapped(point.getExemplars(), SdkMetricsMapper::exemplar);
    }

    private static Exemplar exemplar(ExemplarData exemplar) {
        var value = switch (exemplar) {
            case LongExemplarData number -> NumberPoint.longValue(number.getValue());
            case DoubleExemplarData number -> NumberPoint.doubleValue(number.getValue());
            default -> throw new IllegalArgumentException(
                    "Unsupported OpenTelemetry exemplar type: " + exemplar.getClass().getName());
        };
        var context = exemplar.getSpanContext();
        return new Exemplar(
                attributesOf(exemplar.getFilteredAttributes()),
                exemplar.getEpochNanos(),
                value,
                spanId(context),
                traceId(context));
    }

    private static OptionalDouble optional(boolean present, double value) {
        return present ? OptionalDouble.of(value) : OptionalDouble.empty();
    }

    private static Metric.AggregationTemporality temporality(AggregationTemporality temporality) {
        return switch (temporality) {
            case DELTA -> Metric.AggregationTemporality.DELTA;
            case CUMULATIVE -> Metric.AggregationTemporality.CUMULATIVE;
        };
    }
}
