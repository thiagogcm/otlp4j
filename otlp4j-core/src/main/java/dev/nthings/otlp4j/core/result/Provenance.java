package dev.nthings.otlp4j.core.result;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Objects;

/// The component that produced a delivery result, and the signal the result is for.
public record Provenance(ComponentId componentId, ComponentKind kind, SignalDescriptor<?> signal) {

    /// Rejects nulls.
    public Provenance {
        Objects.requireNonNull(componentId, "componentId");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(signal, "signal");
    }
}
