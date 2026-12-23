package dev.nthings.otlp4j.core.signal;

import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.TracesData;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/// Cuts a batch into batches of at most a number of items, in wire order. Every part repeats the resource
/// and scope of the items it holds.
final class BatchSplitter {

    private BatchSplitter() {}

    /// A run of `size` items sharing one resource and scope. `slice` re-wraps any range of the run as
    /// a resource group holding only that range.
    private record Run<G>(int size, Slice<G> slice) {}

    @FunctionalInterface
    private interface Slice<G> {
        G of(int from, int to);
    }

    /// Rebuilds a resource group around one scope's replacement items.
    @FunctionalInterface
    private interface Regroup<R, S, I> {
        R of(R resource, S scope, List<I> items);
    }

    /// Cuts `runs` into batches of at most `maxItems` items, in wire order. A run without items is
    /// emitted once and counts nothing, which keeps a metric that has no data points.
    private static <T, G> List<T> chunk(List<Run<G>> runs, long maxItems, Function<List<G>, T> batch) {
        var result = new ArrayList<T>();
        var current = new ArrayList<G>();
        long count = 0;
        for (var run : runs) {
            if (run.size() == 0) {
                current.add(run.slice().of(0, 0));
                continue;
            }
            var i = 0;
            while (i < run.size()) {
                var take = (int) Math.min(maxItems - count, run.size() - i);
                current.add(run.slice().of(i, i + take));
                count += take;
                i += take;
                if (count == maxItems) {
                    result.add(batch.apply(current));
                    current = new ArrayList<>();
                    count = 0;
                }
            }
        }
        if (!current.isEmpty()) {
            result.add(batch.apply(current));
        }
        return List.copyOf(result);
    }

    /// The runs of a batch whose items sit directly in its scope groups: one run per scope that has
    /// items.
    private static <R, S, I> List<Run<R>> scopeRuns(
            List<R> resources, Function<R, List<S>> scopes, Function<S, List<I>> items,
            Regroup<R, S, I> regroup) {
        var runs = new ArrayList<Run<R>>();
        for (var resource : resources) {
            for (var scope : scopes.apply(resource)) {
                var scopeItems = items.apply(scope);
                if (!scopeItems.isEmpty()) {
                    runs.add(new Run<>(scopeItems.size(),
                            (from, to) -> regroup.of(resource, scope, scopeItems.subList(from, to))));
                }
            }
        }
        return runs;
    }

    static List<TracesData> traces(TracesData batch, long maxItems) {
        var runs = scopeRuns(
                batch.resourceSpans(), TracesData.ResourceSpans::scopeSpans, TracesData.ScopeSpans::spans,
                (rs, ss, spans) -> new TracesData.ResourceSpans(rs.resource(), rs.schemaUrl(),
                        List.of(new TracesData.ScopeSpans(ss.scope(), ss.schemaUrl(), spans))));
        return chunk(runs, maxItems, TracesData::new);
    }

    static List<LogsData> logs(LogsData batch, long maxItems) {
        var runs = scopeRuns(
                batch.resourceLogs(), LogsData.ResourceLogs::scopeLogs, LogsData.ScopeLogs::logRecords,
                (rl, sl, records) -> new LogsData.ResourceLogs(rl.resource(), rl.schemaUrl(),
                        List.of(new LogsData.ScopeLogs(sl.scope(), sl.schemaUrl(), records))));
        return chunk(runs, maxItems, LogsData::new);
    }

    static List<ProfilesData> profiles(ProfilesData batch, long maxItems) {
        var runs = scopeRuns(
                batch.resourceProfiles(), ProfilesData.ResourceProfiles::scopeProfiles,
                ProfilesData.ScopeProfiles::profiles,
                (rp, sp, profiles) -> new ProfilesData.ResourceProfiles(rp.resource(), rp.schemaUrl(),
                        List.of(new ProfilesData.ScopeProfiles(sp.scope(), sp.schemaUrl(), profiles))));
        return chunk(runs, maxItems, ProfilesData::new);
    }

    /// Metrics count data points, so each metric is its own run and a slice keeps a range of its
    /// points.
    static List<MetricsData> metrics(MetricsData batch, long maxItems) {
        var runs = new ArrayList<Run<MetricsData.ResourceMetrics>>();
        for (var rm : batch.resourceMetrics()) {
            for (var sm : rm.scopeMetrics()) {
                for (var metric : sm.metrics()) {
                    runs.add(new Run<>(metricPointCount(metric),
                            (from, to) -> wrapMetric(rm, sm, sliceMetric(metric, from, to))));
                }
            }
        }
        return chunk(runs, maxItems, MetricsData::new);
    }

    private static MetricsData.ResourceMetrics wrapMetric(
            MetricsData.ResourceMetrics rm, MetricsData.ScopeMetrics sm, Metric metric) {
        return new MetricsData.ResourceMetrics(rm.resource(), rm.schemaUrl(),
                List.of(new MetricsData.ScopeMetrics(sm.scope(), sm.schemaUrl(), List.of(metric))));
    }

    private static int metricPointCount(Metric metric) {
        return switch (metric.data()) {
            case Metric.NoData ignored -> 0;
            case Metric.Gauge g -> g.points().size();
            case Metric.Sum s -> s.points().size();
            case Metric.Histogram h -> h.points().size();
            case Metric.ExponentialHistogram e -> e.points().size();
            case Metric.Summary s -> s.points().size();
        };
    }

    private static Metric sliceMetric(Metric metric, int from, int to) {
        Metric.Data data = switch (metric.data()) {
            case Metric.NoData n -> n;
            case Metric.Gauge g -> new Metric.Gauge(g.points().subList(from, to));
            case Metric.Sum s -> new Metric.Sum(s.points().subList(from, to), s.temporality(), s.monotonic());
            case Metric.Histogram h -> new Metric.Histogram(h.points().subList(from, to), h.temporality());
            case Metric.ExponentialHistogram e ->
                    new Metric.ExponentialHistogram(e.points().subList(from, to), e.temporality());
            case Metric.Summary s -> new Metric.Summary(s.points().subList(from, to));
        };
        return new Metric(metric.name(), metric.description(), metric.unit(), data, metric.metadata());
    }
}
