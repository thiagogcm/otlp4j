package dev.nthings.otlp4j.core.component;

import java.util.Objects;

/// A component's id, in the `type[/name]` form of the OpenTelemetry Collector: `otlp`, or `otlp/secondary` for
/// another component of the same type.
///
/// @param type the component type, never blank
/// @param name the name, or the empty string
public record ComponentId(String type, String name) {

    /// Rejects a blank type.
    public ComponentId {
        if (type == null || type.isBlank()) {
            throw new IllegalArgumentException("component type must be non-blank");
        }
        Objects.requireNonNull(name, "name");
    }

    /// Parses the `type[/name]` form. Only the first `/` separates, so a name may contain more.
    public static ComponentId parse(String id) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("component id must be non-blank");
        }
        var slash = id.indexOf('/');
        if (slash < 0) {
            return new ComponentId(id, "");
        }
        return new ComponentId(id.substring(0, slash), id.substring(slash + 1));
    }

    /// The `type[/name]` form.
    @Override
    public String toString() {
        return name.isEmpty() ? type : type + "/" + name;
    }
}
