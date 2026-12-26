package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/// Builds a batch from spans of other batches. Spans with equal resources and scopes end up in one group.
final class SpanGroups {

    private record ResourceKey(Resource resource, String schemaUrl) {}

    private record ScopeKey(InstrumentationScope scope, String schemaUrl) {}

    private final Map<ResourceKey, Map<ScopeKey, List<Span>>> groups = new LinkedHashMap<>();

    private TracesData.@Nullable ScopeSpans lastSource;
    private List<Span> last = List.of();
    private int count;

    /// The spans collected for the resource and scope of `source`, to add more to.
    List<Span> like(TracesData.ResourceSpans resource, TracesData.ScopeSpans source) {
        // Spans come in runs from one group, and comparing resources takes longer than anything else here.
        if (source != lastSource) {
            last = groups.computeIfAbsent(new ResourceKey(resource.resource(), resource.schemaUrl()),
                            _ -> new LinkedHashMap<>())
                    .computeIfAbsent(new ScopeKey(source.scope(), source.schemaUrl()), _ -> {
                        count++;
                        return new ArrayList<>();
                    });
            lastSource = source;
        }
        return last;
    }

    /// The number of groups so far, each with a resource and a scope of its own.
    int count() {
        return count;
    }

    TracesData toData() {
        return new TracesData(groups.entrySet().stream()
                .map(resource -> new TracesData.ResourceSpans(
                        resource.getKey().resource(), resource.getKey().schemaUrl(),
                        resource.getValue().entrySet().stream()
                                .map(scope -> new TracesData.ScopeSpans(
                                        scope.getKey().scope(), scope.getKey().schemaUrl(), scope.getValue()))
                                .toList()))
                .toList());
    }
}
