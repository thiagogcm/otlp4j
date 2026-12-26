package dev.nthings.otlp4j.components.connector;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.DoubleValues;
import dev.nthings.otlp4j.model.HistogramPoint;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.Metric.AggregationTemporality;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.Resource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/// The series of a span metrics connector and the time window they are in. Not thread-safe.
///
/// Every emission ends the current window and starts the next one, so the windows of a delta series
/// touch without overlapping. A series starts with the window its first span arrived in.
final class SeriesTable {

    private static final InstrumentationScope SCOPE = InstrumentationScope.of("dev.nthings.otlp4j.components");

    private final AggregationTemporality temporality;
    private final int maxSeries;
    private final long expirationNanos;
    private final DoubleValues boundsSeconds;
    private final String instanceId;

    private Map<SeriesKey, Series> series = new HashMap<>();
    private long windowStart;

    /// @param instanceId the value of [SeriesKey#INSTANCE_ID] on every point
    /// @param now        the start of the first window, in epoch nanoseconds
    SeriesTable(SpanMetrics settings, String instanceId, long now) {
        this.temporality = settings.temporality();
        this.maxSeries = settings.maxSeries();
        this.expirationNanos = TimeUnit.NANOSECONDS.convert(settings.seriesExpiration());
        this.boundsSeconds = DoubleValues.of(
                settings.durationBounds().stream().mapToDouble(bound -> bound.toNanos() / 1e9).toArray());
        this.instanceId = instanceId;
        this.windowStart = now;
    }

    /// Adds the durations of the spans that arrived at `now`.
    void add(Map<SeriesKey, Durations> arrived, long now) {
        arrived.forEach((key, durations) -> add(key, durations, windowStart, now));
    }

    /// Ends the window at `now`. Cumulative series carry on, and delta series start over. The caller
    /// reports the outcome of the emission with [#delivered] or, for a retryable refusal, [#restore].
    Emission emit(long now) {
        var end = Math.max(windowStart, now);
        windowStart = end;
        if (temporality == AggregationTemporality.DELTA) {
            var ended = series;
            series = new HashMap<>();
            return new Emission(() -> metrics(ended, end), end, ended);
        }
        // These series change with the next spans.
        var metrics = metrics(series, end);
        return new Emission(() -> metrics, end, Map.of());
    }

    /// Removes the cumulative series that had expired when the delivered emission was made. They stay
    /// until then, because no other emission may have delivered their last values.
    void delivered(Emission emission) {
        if (temporality == AggregationTemporality.CUMULATIVE) {
            series.values().removeIf(current -> emission.end() - current.lastArrival >= expirationNanos);
        }
    }

    /// Takes back an emission that was refused, so that the next one includes it.
    void restore(Emission emission) {
        emission.ended().forEach((key, ended) -> add(key, ended.durations, ended.start, ended.lastArrival));
    }

    private void add(SeriesKey key, Durations durations, long start, long lastArrival) {
        var current = series.get(key);
        if (current == null && series.size() >= maxSeries) {
            key = SeriesKey.Overflow.INSTANCE;
            current = series.get(key);
        }
        if (current == null) {
            series.put(key, new Series(durations, start, lastArrival));
        } else {
            current.add(durations, start, lastArrival);
        }
    }

    /// Reads no more than `series` and the settings.
    private MetricsData metrics(Map<SeriesKey, Series> series, long end) {
        var services = new LinkedHashMap<Attributes, Points>();
        series.forEach((key, current) -> services
                .computeIfAbsent(key.resource(), resource -> new Points(new ArrayList<>(), new ArrayList<>()))
                .add(current, current.attributes(key, instanceId), boundsSeconds, end));
        var groups = new ArrayList<MetricsData.ResourceMetrics>(services.size());
        services.forEach((resource, points) -> groups.add(new MetricsData.ResourceMetrics(
                Resource.of(resource), "",
                List.of(new MetricsData.ScopeMetrics(SCOPE, "", points.metrics(temporality))))));
        return new MetricsData(groups);
    }

    /// The metrics of one window.
    ///
    /// @param metrics gives the metrics to deliver. Whoever ended the window asks for them without keeping others
    ///                from the table, which for delta series is when they are made
    /// @param end     the end of the window, in epoch nanoseconds
    /// @param ended   the series that ended with the window, needed to [#restore] it. Empty for cumulative
    ///                series, whose next emission covers this one anyway
    record Emission(Supplier<MetricsData> metrics, long end, Map<SeriesKey, Series> ended) {}

    /// One series: the durations of its spans, when it started, and when its last span arrived.
    static final class Series {

        private final Durations durations;
        private long start;
        private long lastArrival;
        private @Nullable Attributes attributes;

        private Series(Durations durations, long start, long lastArrival) {
            this.durations = durations;
            this.start = start;
            this.lastArrival = lastArrival;
        }

        private void add(Durations added, long since, long arrived) {
            durations.add(added);
            start = Math.min(start, since);
            lastArrival = Math.max(lastArrival, arrived);
        }

        /// The attributes of its points, which stay the same as long as it lasts.
        private Attributes attributes(SeriesKey key, String instanceId) {
            if (attributes == null) {
                attributes = key.attributes().with(SeriesKey.INSTANCE_ID, instanceId);
            }
            return attributes;
        }
    }

    /// The points of one service, one of each kind per series.
    private record Points(List<NumberPoint> calls, List<HistogramPoint> durations) {

        void add(Series series, Attributes attributes, DoubleValues bounds, long end) {
            var count = series.durations.count();
            calls.add(NumberPoint.of(attributes, series.start, end, count));
            durations.add(HistogramPoint.builder()
                    .attributes(attributes)
                    .startEpochNanos(series.start)
                    .epochNanos(end)
                    .count(count)
                    .sum(series.durations.sumSeconds())
                    .bucketCounts(series.durations.bucketCounts())
                    .explicitBounds(bounds)
                    .build());
        }

        List<Metric> metrics(AggregationTemporality temporality) {
            return List.of(
                    new Metric("traces.span.metrics.calls", "Number of spans", "{span}",
                            new Metric.Sum(calls, temporality, true), Attributes.empty()),
                    new Metric("traces.span.metrics.duration", "Duration of spans", "s",
                            new Metric.Histogram(durations, temporality), Attributes.empty()));
        }
    }
}
