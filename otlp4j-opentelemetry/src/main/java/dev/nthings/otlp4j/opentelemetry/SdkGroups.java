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

    /// Builds the group of `owner`, which is a resource or a scope.
    @FunctionalInterface
    interface Grouping<O, C, G> {
        G of(O owner, String schemaUrl, List<C> children);
    }

    private record Owner<O>(O value, String schemaUrl) {}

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
        var groups = new LinkedHashMap<Owner<Resource>, Map<Owner<InstrumentationScope>, List<V>>>();
        for (var sdkItem : items) {
            groups.computeIfAbsent(resourceOf(resource.apply(sdkItem)), _ -> new LinkedHashMap<>())
                    .computeIfAbsent(scopeOf(scope.apply(sdkItem)), _ -> new ArrayList<>())
                    .add(item.apply(sdkItem));
        }
        var resourceGroups = new ArrayList<R>(groups.size());
        groups.forEach((resourceOwner, scopes) -> {
            var scopeGroups = new ArrayList<S>(scopes.size());
            scopes.forEach((scopeOwner, values) ->
                    scopeGroups.add(scopeGroup.of(scopeOwner.value(), scopeOwner.schemaUrl(), values)));
            resourceGroups.add(resourceGroup.of(resourceOwner.value(), resourceOwner.schemaUrl(), scopeGroups));
        });
        return resourceGroups;
    }

    private static Owner<Resource> resourceOf(io.opentelemetry.sdk.resources.Resource resource) {
        return new Owner<>(
                new Resource(attributesOf(resource.getAttributes()), 0), nullToEmpty(resource.getSchemaUrl()));
    }

    private static Owner<InstrumentationScope> scopeOf(InstrumentationScopeInfo scope) {
        return new Owner<>(
                new InstrumentationScope(
                        scope.getName(), nullToEmpty(scope.getVersion()), attributesOf(scope.getAttributes()), 0),
                nullToEmpty(scope.getSchemaUrl()));
    }
}
