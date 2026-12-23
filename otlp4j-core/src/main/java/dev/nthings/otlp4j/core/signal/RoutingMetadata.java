package dev.nthings.otlp4j.core.signal;

import dev.nthings.otlp4j.model.Attributes;
import java.util.List;
import java.util.Objects;

/// What a [Payload] tells routing and filtering without being decoded. It has no item-level attributes,
/// because reading those means walking the payload.
public interface RoutingMetadata {

    /// @param resources the attributes of each resource group, in order
    static RoutingMetadata of(List<Attributes> resources) {
        Objects.requireNonNull(resources, "resources");
        return new ResourceRoutingMetadata(resources);
    }

    /// The attributes of each resource group, in order.
    List<Attributes> resources();
}
