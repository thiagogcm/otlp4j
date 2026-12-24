package dev.nthings.otlp4j.model;

import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/// A batch of metrics, grouped by [Resource] and then by [InstrumentationScope].
public record MetricsData(List<ResourceMetrics> resourceMetrics) implements SignalData {

    public MetricsData {
        resourceMetrics = List.copyOf(resourceMetrics);
    }

    /// Wraps `metrics` under one `resource` and `scope`.
    public static MetricsData of(Resource resource, InstrumentationScope scope, List<Metric> metrics) {
        return new MetricsData(
                List.of(new ResourceMetrics(resource, "", List.of(new ScopeMetrics(scope, "", metrics)))));
    }

    /// Wraps `metrics` under one `resource` and `scope`.
    public static MetricsData of(Resource resource, InstrumentationScope scope, Metric... metrics) {
        return of(resource, scope, List.of(metrics));
    }

    /// All metrics in the batch, as a new list. [#forEachMetric] visits them without allocating one.
    public List<Metric> metrics() {
        return resourceMetrics.stream()
                .flatMap(rm -> rm.scopeMetrics().stream())
                .flatMap(sm -> sm.metrics().stream())
                .toList();
    }

    public void forEachMetric(Consumer<? super Metric> action) {
        Objects.requireNonNull(action, "action");
        for (var resource : resourceMetrics) {
            for (var scope : resource.scopeMetrics()) {
                for (var metric : scope.metrics()) {
                    action.accept(metric);
                }
            }
        }
    }

    /// The number of data points across every metric in the batch.
    public long dataPointCount() {
        var count = 0L;
        for (var resource : resourceMetrics) {
            for (var scope : resource.scopeMetrics()) {
                for (var metric : scope.metrics()) {
                    count += metric.data().points().size();
                }
            }
        }
        return count;
    }

    @Override
    public long itemCount() {
        return dataPointCount();
    }

    /// Replaces every resource with `mapper`'s result, which must be non-null.
    public MetricsData mapResources(UnaryOperator<Resource> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return withResourceMetrics(Rewrites.map(resourceMetrics, group -> group.withResource(
                Objects.requireNonNull(mapper.apply(group.resource()), "mapper returned null"))));
    }

    /// Keeps only the groups whose resource `keep` accepts. The metrics of a rejected resource go with it.
    public MetricsData filterResources(Predicate<? super Resource> keep) {
        Objects.requireNonNull(keep, "keep");
        return withResourceMetrics(Rewrites.filter(resourceMetrics, group -> keep.test(group.resource())));
    }

    /// Replaces every metric with `mapper`'s result, which must be non-null.
    public MetricsData mapMetrics(UnaryOperator<Metric> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return withResourceMetrics(Rewrites.map(resourceMetrics, resource -> resource.withScopeMetrics(
                Rewrites.map(resource.scopeMetrics(), scope -> scope.withMetrics(
                        Rewrites.map(scope.metrics(), mapper))))));
    }

    /// Keeps only the metrics that `keep` accepts, and removes the groups that this leaves empty.
    public MetricsData filterMetrics(Predicate<? super Metric> keep) {
        Objects.requireNonNull(keep, "keep");
        return withResourceMetrics(Rewrites.prune(
                resourceMetrics,
                resource -> resource.withScopeMetrics(Rewrites.prune(
                        resource.scopeMetrics(),
                        scope -> scope.withMetrics(Rewrites.filter(scope.metrics(), keep)),
                        scope -> scope.metrics().isEmpty())),
                resource -> resource.scopeMetrics().stream().allMatch(scope -> scope.metrics().isEmpty())));
    }

    private MetricsData withResourceMetrics(List<ResourceMetrics> replacement) {
        return replacement == resourceMetrics ? this : new MetricsData(replacement);
    }

    /// The metrics of one resource.
    public record ResourceMetrics(
            Resource resource, String schemaUrl, List<ScopeMetrics> scopeMetrics) {
        public ResourceMetrics {
            scopeMetrics = List.copyOf(scopeMetrics);
        }

        ResourceMetrics withResource(Resource replacement) {
            return replacement == resource ? this : new ResourceMetrics(replacement, schemaUrl, scopeMetrics);
        }

        ResourceMetrics withScopeMetrics(List<ScopeMetrics> replacement) {
            return replacement == scopeMetrics ? this : new ResourceMetrics(resource, schemaUrl, replacement);
        }
    }

    /// The metrics of one instrumentation scope.
    public record ScopeMetrics(
            InstrumentationScope scope, String schemaUrl, List<Metric> metrics) {
        public ScopeMetrics {
            metrics = List.copyOf(metrics);
        }

        ScopeMetrics withMetrics(List<Metric> replacement) {
            return replacement == metrics ? this : new ScopeMetrics(scope, schemaUrl, replacement);
        }
    }
}
