package dev.nthings.otlp4j.model;

import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;

/// A batch of spans, grouped by [Resource] and then by [InstrumentationScope].
public record TracesData(List<ResourceSpans> resourceSpans) implements SignalData {

    public TracesData {
        resourceSpans = List.copyOf(resourceSpans);
    }

    /// Wraps `spans` under one `resource` and `scope`.
    public static TracesData of(Resource resource, InstrumentationScope scope, List<Span> spans) {
        return new TracesData(List.of(new ResourceSpans(resource, "", List.of(new ScopeSpans(scope, "", spans)))));
    }

    /// Wraps `spans` under one `resource` and `scope`.
    public static TracesData of(Resource resource, InstrumentationScope scope, Span... spans) {
        return of(resource, scope, List.of(spans));
    }

    /// All spans in the batch, as a new list. [#forEachSpan] visits them without allocating one.
    public List<Span> spans() {
        return resourceSpans.stream()
                .flatMap(rs -> rs.scopeSpans().stream())
                .flatMap(ss -> ss.spans().stream())
                .toList();
    }

    public void forEachSpan(Consumer<? super Span> action) {
        Objects.requireNonNull(action, "action");
        for (var resource : resourceSpans) {
            for (var scope : resource.scopeSpans()) {
                for (var span : scope.spans()) {
                    action.accept(span);
                }
            }
        }
    }

    public int spanCount() {
        var count = 0;
        for (var resource : resourceSpans) {
            for (var scope : resource.scopeSpans()) {
                count += scope.spans().size();
            }
        }
        return count;
    }

    @Override
    public long itemCount() {
        return spanCount();
    }

    /// Replaces every resource with `mapper`'s result, which must be non-null.
    public TracesData mapResources(UnaryOperator<Resource> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return withResourceSpans(Rewrites.map(resourceSpans, group -> group.withResource(
                Objects.requireNonNull(mapper.apply(group.resource()), "mapper returned null"))));
    }

    /// Keeps only the groups whose resource `keep` accepts. The spans of a rejected resource go with it.
    public TracesData filterResources(Predicate<? super Resource> keep) {
        Objects.requireNonNull(keep, "keep");
        return withResourceSpans(Rewrites.filter(resourceSpans, group -> keep.test(group.resource())));
    }

    /// Replaces every span with `mapper`'s result, which must be non-null.
    public TracesData mapSpans(UnaryOperator<Span> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return withResourceSpans(Rewrites.map(resourceSpans, resource -> resource.withScopeSpans(
                Rewrites.map(resource.scopeSpans(), scope -> scope.withSpans(
                        Rewrites.map(scope.spans(), mapper))))));
    }

    /// Keeps only the spans that `keep` accepts, and removes the groups that this leaves empty.
    public TracesData filterSpans(Predicate<? super Span> keep) {
        Objects.requireNonNull(keep, "keep");
        return replaceOrRemoveSpans(span -> keep.test(span) ? span : null);
    }

    /// Replaces every span with `mapper`'s result, or removes it when that is null, and removes the groups that this
    /// leaves empty. It is [#filterSpans] and [#mapSpans] in one pass.
    public TracesData replaceOrRemoveSpans(Function<? super Span, @Nullable Span> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return withResourceSpans(Rewrites.prune(
                resourceSpans,
                resource -> resource.withScopeSpans(Rewrites.prune(
                        resource.scopeSpans(),
                        scope -> scope.withSpans(Rewrites.mapOrRemove(scope.spans(), mapper)),
                        scope -> scope.spans().isEmpty())),
                resource -> resource.scopeSpans().stream().allMatch(scope -> scope.spans().isEmpty())));
    }

    private TracesData withResourceSpans(List<ResourceSpans> replacement) {
        return replacement == resourceSpans ? this : new TracesData(replacement);
    }

    /// The spans of one resource.
    public record ResourceSpans(Resource resource, String schemaUrl, List<ScopeSpans> scopeSpans) {
        public ResourceSpans {
            scopeSpans = List.copyOf(scopeSpans);
        }

        ResourceSpans withResource(Resource replacement) {
            return replacement == resource ? this : new ResourceSpans(replacement, schemaUrl, scopeSpans);
        }

        ResourceSpans withScopeSpans(List<ScopeSpans> replacement) {
            return replacement == scopeSpans ? this : new ResourceSpans(resource, schemaUrl, replacement);
        }
    }

    /// The spans of one instrumentation scope.
    public record ScopeSpans(InstrumentationScope scope, String schemaUrl, List<Span> spans) {
        public ScopeSpans {
            spans = List.copyOf(spans);
        }

        ScopeSpans withSpans(List<Span> replacement) {
            return replacement == spans ? this : new ScopeSpans(scope, schemaUrl, replacement);
        }
    }
}
