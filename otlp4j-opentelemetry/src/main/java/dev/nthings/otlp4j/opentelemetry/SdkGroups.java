package dev.nthings.otlp4j.opentelemetry;

import static dev.nthings.otlp4j.opentelemetry.SdkValues.attributesOf;
import static dev.nthings.otlp4j.opentelemetry.SdkValues.nullToEmpty;

import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import io.opentelemetry.sdk.common.InstrumentationScopeInfo;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/// Nests SDK data the way OTLP does, by resource and then by scope. The SDK exports flat collections, in which
/// each item names its own.
final class SdkGroups {

    /// Builds the group of `owner`, which is a resource or a scope. Its schema URL is not a part of it in the model.
    @FunctionalInterface
    interface Grouping<O, C, G> {
        G of(O owner, String schemaUrl, List<C> children);
    }

    private SdkGroups() {}

    /// Groups `items` in the order in which their resources and scopes first appear.
    ///
    /// @param item maps an SDK item to the item of the model
    static <I, V, S, R> List<R> of(
            Collection<I> items,
            Function<I, io.opentelemetry.sdk.resources.Resource> resource,
            Function<I, InstrumentationScopeInfo> scope,
            Function<I, V> item,
            Grouping<InstrumentationScope, V, S> scopeGroup,
            Grouping<Resource, S, R> resourceGroup) {
        var groups = new LinkedHashMap<
                io.opentelemetry.sdk.resources.Resource, Map<InstrumentationScopeInfo, List<V>>>();
        // A provider has one resource, and items that follow each other often have the same scope.
        io.opentelemetry.sdk.resources.Resource lastResource = null;
        InstrumentationScopeInfo lastScope = null;
        Map<InstrumentationScopeInfo, List<V>> scopes = Map.of();
        List<V> values = List.of();
        for (var sdkItem : items) {
            var itsResource = resource.apply(sdkItem);
            var itsScope = scope.apply(sdkItem);
            if (itsResource != lastResource) {
                scopes = groups.computeIfAbsent(itsResource, _ -> new LinkedHashMap<>());
                lastResource = itsResource;
                lastScope = null;
            }
            if (itsScope != lastScope) {
                values = scopes.computeIfAbsent(itsScope, _ -> new ArrayList<>());
                lastScope = itsScope;
            }
            values.add(item.apply(sdkItem));
        }
        var resourceGroups = new ArrayList<R>(groups.size());
        groups.forEach((sdkResource, itsScopes) -> {
            var scopeGroups = new ArrayList<S>(itsScopes.size());
            itsScopes.forEach((sdkScope, itsValues) ->
                    scopeGroups.add(scopeGroup.of(scopeOf(sdkScope), nullToEmpty(sdkScope.getSchemaUrl()), itsValues)));
            resourceGroups.add(resourceGroup.of(
                    new Resource(attributesOf(sdkResource.getAttributes()), 0),
                    nullToEmpty(sdkResource.getSchemaUrl()),
                    scopeGroups));
        });
        return resourceGroups;
    }

    private static InstrumentationScope scopeOf(InstrumentationScopeInfo scope) {
        return new InstrumentationScope(
                scope.getName(), nullToEmpty(scope.getVersion()), attributesOf(scope.getAttributes()), 0);
    }
}
