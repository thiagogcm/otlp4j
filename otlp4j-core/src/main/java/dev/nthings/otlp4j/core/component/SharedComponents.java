package dev.nthings.otlp4j.core.component;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/// What the components of one id share within one gateway build. An exporter that carries several signals is
/// created once per signal, and keeps here the connection they all use.
public final class SharedComponents {

    private final Map<ComponentId, Object> instances = new HashMap<>();

    /// The object shared under `id`, created on the first call. Every call for one id must ask for the same
    /// type, which holds because one factory serves the id.
    @SuppressWarnings("unchecked")
    public <T> T computeIfAbsent(ComponentId id, Supplier<? extends T> factory) {
        return (T) instances.computeIfAbsent(id, _ -> factory.get());
    }
}
