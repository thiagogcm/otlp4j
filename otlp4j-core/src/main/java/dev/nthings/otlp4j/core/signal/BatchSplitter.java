package dev.nthings.otlp4j.core.signal;

import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.TracesData;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/// Cuts a batch into batches of at most a number of items, in wire order. Every part repeats the resource
/// and scope of the items it holds, once for all that follow each other in the same group.
final class BatchSplitter {

    private BatchSplitter() {}

    /// Rebuilds a group with another content.
    @FunctionalInterface
    private interface Regroup<G, C> {
        G with(G group, List<C> content);
    }

    /// Collects the parts of one batch.
    ///
    /// @param <B> the batch
    /// @param <R> its resource groups
    /// @param <S> their scope groups
    /// @param <I> what these contain
    private static final class Parts<B, R, S, I> {

        private final long maxItems;
        private final Function<List<R>, B> batch;
        private final Regroup<R, S> resourceWith;
        private final Regroup<S, I> scopeWith;
        private final List<B> finished = new ArrayList<>();

        // The part that is being filled. The groups are open: more may be added to them.
        private List<R> resources = new ArrayList<>();
        private List<S> scopes = new ArrayList<>();
        private List<I> contents = new ArrayList<>();
        private @Nullable R resource;
        private @Nullable S scope;
        private long count;

        Parts(long maxItems, Function<List<R>, B> batch, Regroup<R, S> resourceWith, Regroup<S, I> scopeWith) {
            this.maxItems = maxItems;
            this.batch = batch;
            this.resourceWith = resourceWith;
            this.scopeWith = scopeWith;
        }

        /// How many items the part can still take, at least one.
        int room(int items) {
            return (int) Math.min(maxItems - count, items);
        }

        /// Adds `added`, which comes from these groups and counts as `items` items, no more than there is room for.
        void add(R ofResource, S ofScope, List<I> added, int items) {
            if (ofScope != scope || ofResource != resource) {
                closeScope();
                if (ofResource != resource) {
                    closeResource();
                    resource = ofResource;
                }
                scope = ofScope;
            }
            contents.addAll(added);
            count += items;
            if (count == maxItems) {
                closePart();
            }
        }

        List<B> finish() {
            if (scope != null) {
                closePart();
            }
            return List.copyOf(finished);
        }

        private void closeScope() {
            if (scope != null) {
                scopes.add(scopeWith.with(scope, contents));
                contents = new ArrayList<>();
                scope = null;
            }
        }

        private void closeResource() {
            if (resource != null) {
                resources.add(resourceWith.with(resource, scopes));
                scopes = new ArrayList<>();
                resource = null;
            }
        }

        private void closePart() {
            closeScope();
            closeResource();
            finished.add(batch.apply(resources));
            resources = new ArrayList<>();
            count = 0;
        }
    }

    /// Cuts a batch whose items sit directly in its scope groups.
    private static <B, R, S, I> List<B> split(List<R> resources, Function<R, List<S>> scopes,
            Function<S, List<I>> items, Parts<B, R, S, I> parts) {
        for (var resource : resources) {
            for (var scope : scopes.apply(resource)) {
                var all = items.apply(scope);
                for (var from = 0; from < all.size(); ) {
                    var taken = parts.room(all.size() - from);
                    parts.add(resource, scope, all.subList(from, from + taken), taken);
                    from += taken;
                }
            }
        }
        return parts.finish();
    }

    static List<TracesData> traces(TracesData batch, long maxItems) {
        return split(
                batch.resourceSpans(), TracesData.ResourceSpans::scopeSpans, TracesData.ScopeSpans::spans,
                new Parts<>(maxItems, TracesData::new,
                        (resource, scopes) -> new TracesData.ResourceSpans(
                                resource.resource(), resource.schemaUrl(), scopes),
                        (scope, spans) -> new TracesData.ScopeSpans(scope.scope(), scope.schemaUrl(), spans)));
    }

    static List<LogsData> logs(LogsData batch, long maxItems) {
        return split(
                batch.resourceLogs(), LogsData.ResourceLogs::scopeLogs, LogsData.ScopeLogs::logRecords,
                new Parts<>(maxItems, LogsData::new,
                        (resource, scopes) -> new LogsData.ResourceLogs(
                                resource.resource(), resource.schemaUrl(), scopes),
                        (scope, records) -> new LogsData.ScopeLogs(scope.scope(), scope.schemaUrl(), records)));
    }

    static List<ProfilesData> profiles(ProfilesData batch, long maxItems) {
        return split(
                batch.resourceProfiles(), ProfilesData.ResourceProfiles::scopeProfiles,
                ProfilesData.ScopeProfiles::profiles,
                new Parts<>(maxItems, ProfilesData::new,
                        (resource, scopes) -> new ProfilesData.ResourceProfiles(
                                resource.resource(), resource.schemaUrl(), scopes),
                        (scope, profiles) -> new ProfilesData.ScopeProfiles(
                                scope.scope(), scope.schemaUrl(), profiles)));
    }

    /// Metrics count data points, so a metric may be cut as well. One without points counts nothing and is kept.
    static List<MetricsData> metrics(MetricsData batch, long maxItems) {
        var parts = new Parts<MetricsData, MetricsData.ResourceMetrics, MetricsData.ScopeMetrics, Metric>(
                maxItems, MetricsData::new,
                (resource, scopes) -> new MetricsData.ResourceMetrics(
                        resource.resource(), resource.schemaUrl(), scopes),
                (scope, metrics) -> new MetricsData.ScopeMetrics(scope.scope(), scope.schemaUrl(), metrics));
        for (var resource : batch.resourceMetrics()) {
            for (var scope : resource.scopeMetrics()) {
                for (var metric : scope.metrics()) {
                    var points = metric.data().points().size();
                    var from = 0;
                    do {
                        var taken = parts.room(points - from);
                        var slice = taken == points ? metric : sliceMetric(metric, from, from + taken);
                        parts.add(resource, scope, List.of(slice), taken);
                        from += taken;
                    } while (from < points);
                }
            }
        }
        return parts.finish();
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
