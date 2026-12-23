package dev.nthings.otlp4j.core.component;

import java.util.Objects;

/// What a factory receives to create one component.
///
/// @param id               the id the component is registered under
/// @param base             the metrics, spans, and clock it uses
/// @param sharedComponents what it shares with the other components of its id
public record CreateContext(ComponentId id, ComponentContext base, SharedComponents sharedComponents) {

    /// Rejects nulls.
    public CreateContext {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(base, "base");
        Objects.requireNonNull(sharedComponents, "sharedComponents");
    }

    /// For a component created outside a gateway, which shares nothing.
    public CreateContext(ComponentId id, ComponentContext base) {
        this(id, base, new SharedComponents());
    }
}
