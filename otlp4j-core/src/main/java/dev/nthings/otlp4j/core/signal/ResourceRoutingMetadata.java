package dev.nthings.otlp4j.core.signal;

import dev.nthings.otlp4j.model.Attributes;
import java.util.List;

record ResourceRoutingMetadata(List<Attributes> resources) implements RoutingMetadata {

    ResourceRoutingMetadata {
        resources = List.copyOf(resources);
    }
}
