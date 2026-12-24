package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import java.util.Locale;

/// What identifies a component in a gateway. The id alone does not: a receiver and an exporter may share it.
record ComponentKey(ComponentKind kind, ComponentId id) {

    /// For example `exporter otlp/collector`.
    @Override
    public String toString() {
        return kind.name().toLowerCase(Locale.ROOT) + " " + id;
    }
}
