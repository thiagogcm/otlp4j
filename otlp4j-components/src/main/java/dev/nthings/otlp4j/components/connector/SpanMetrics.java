package dev.nthings.otlp4j.components.connector;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.ConnectorFactory;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Metric.AggregationTemporality;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/// A connector that turns spans into the rate, errors, and duration of every operation of every service, type
/// `span_metrics`:
///
///   - `traces.span.metrics.calls`, a monotonic sum, counts the spans;
///   - `traces.span.metrics.duration`, a histogram in seconds, records how long they took.
///
/// ```java
/// var spanMetrics = gateway.connector(SpanMetrics.defaults().withDimensions("http.route"));
/// gateway.traces().from(in).to(spanMetrics, out);
/// gateway.metrics().from(spanMetrics).to(out);
/// ```
///
/// Both have a series for each service, span name, span kind, and span status, and for each combination of the
/// configured dimensions. The errors are the series whose `status.code` is `STATUS_CODE_ERROR`.
///
/// The connector aggregates in memory and emits every [#interval], so spans are acknowledged before their metrics are
/// delivered.
///
/// @param interval         how often the metrics are emitted, positive
/// @param temporality      whether a point covers everything since its series started (`CUMULATIVE`) or
///                         only what came after the previous emission (`DELTA`)
/// @param dimensions       the attributes that tell series apart besides the built-in ones. Each is read
///                         from the span and, when the span does not have it, from the resource
/// @param durationBounds   the upper bounds of the duration histogram's buckets, positive and increasing
/// @param maxSeries        the most series kept apart, at least one. Spans that would need another one
///                         are counted together in a single overflow series
/// @param seriesExpiration how long a cumulative series is still emitted after its last span, positive.
///                         A series that expires while its metrics cannot be delivered is kept until
///                         they are
public record SpanMetrics(
        Duration interval,
        AggregationTemporality temporality,
        List<String> dimensions,
        List<Duration> durationBounds,
        int maxSeries,
        Duration seriesExpiration)
        implements ConnectorFactory<TracesData, MetricsData> {

    private static final List<Duration> DEFAULT_DURATION_BOUNDS = List.of(
            Duration.ofNanos(500_000), Duration.ofMillis(1), Duration.ofNanos(2_500_000), Duration.ofMillis(5),
            Duration.ofMillis(10), Duration.ofMillis(25), Duration.ofMillis(50), Duration.ofMillis(100),
            Duration.ofMillis(250), Duration.ofMillis(500), Duration.ofSeconds(1), Duration.ofMillis(2_500),
            Duration.ofSeconds(5), Duration.ofSeconds(10), Duration.ofSeconds(30), Duration.ofSeconds(60));

    /// @throws IllegalArgumentException for a value out of range
    public SpanMetrics {
        Objects.requireNonNull(temporality, "temporality");
        dimensions = dimensions.stream().distinct().toList();
        durationBounds = List.copyOf(durationBounds);
        if (!interval.isPositive()) {
            throw new IllegalArgumentException("interval must be positive, got " + interval);
        }
        if (temporality == AggregationTemporality.UNSPECIFIED) {
            throw new IllegalArgumentException("temporality must be CUMULATIVE or DELTA");
        }
        for (var dimension : dimensions) {
            if (SeriesKey.BUILT_IN_ATTRIBUTES.contains(dimension)) {
                throw new IllegalArgumentException("every series already has the attribute " + dimension);
            }
        }
        var previous = Duration.ZERO;
        for (var bound : durationBounds) {
            if (bound.compareTo(previous) <= 0) {
                throw new IllegalArgumentException(
                        "durationBounds must be positive and increasing, got " + durationBounds);
            }
            previous = bound;
        }
        if (maxSeries < 1) {
            throw new IllegalArgumentException("maxSeries must be >= 1, got " + maxSeries);
        }
        if (!seriesExpiration.isPositive()) {
            throw new IllegalArgumentException("seriesExpiration must be positive, got " + seriesExpiration);
        }
    }

    /// Cumulative metrics every 60 seconds with the built-in attributes only, 16 duration bounds from 0.5 milliseconds
    /// to 60 seconds, at most 10,000 series, and expiration after an hour without spans.
    public static SpanMetrics defaults() {
        return new SpanMetrics(
                Duration.ofSeconds(60), AggregationTemporality.CUMULATIVE, List.of(), DEFAULT_DURATION_BOUNDS, 10_000,
                Duration.ofHours(1));
    }

    public SpanMetrics withInterval(Duration interval) {
        return new SpanMetrics(interval, temporality, dimensions, durationBounds, maxSeries, seriesExpiration);
    }

    /// Selects cumulative or delta points. Prometheus and the systems built on it expect cumulative ones.
    public SpanMetrics withTemporality(AggregationTemporality temporality) {
        return new SpanMetrics(interval, temporality, dimensions, durationBounds, maxSeries, seriesExpiration);
    }

    /// Sets the attributes that tell series apart besides the built-in ones, such as `http.route` or
    /// `deployment.environment.name`. Every distinct combination of values is a series.
    public SpanMetrics withDimensions(String... dimensions) {
        return new SpanMetrics(
                interval, temporality, List.of(dimensions), durationBounds, maxSeries, seriesExpiration);
    }

    public SpanMetrics withDurationBounds(Duration... bounds) {
        return new SpanMetrics(interval, temporality, dimensions, List.of(bounds), maxSeries, seriesExpiration);
    }

    public SpanMetrics withMaxSeries(int maxSeries) {
        return new SpanMetrics(interval, temporality, dimensions, durationBounds, maxSeries, seriesExpiration);
    }

    public SpanMetrics withSeriesExpiration(Duration expiration) {
        return new SpanMetrics(interval, temporality, dimensions, durationBounds, maxSeries, expiration);
    }

    @Override
    public String type() {
        return "span_metrics";
    }

    @Override
    public Signal<TracesData> from() {
        return Signal.TRACES;
    }

    @Override
    public Signal<MetricsData> to() {
        return Signal.METRICS;
    }

    @Override
    public Connector<TracesData> create(ComponentContext ctx, Downstream<MetricsData> next) {
        return new SpanMetricsConnector(ctx, this, next);
    }
}
