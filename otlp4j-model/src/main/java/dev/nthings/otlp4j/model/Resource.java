package dev.nthings.otlp4j.model;

import java.util.Objects;

/// The entity that produced the telemetry, such as a service, a host or a container.
public record Resource(Attributes attributes, int droppedAttributesCount) {

    public Resource {
        Objects.requireNonNull(attributes, "attributes");
    }

    public static final Resource EMPTY = new Resource(Attributes.empty(), 0);

    public static Resource of(Attributes attributes) {
        return new Resource(attributes, 0);
    }

    /// A copy whose attribute `key` has this value.
    public Resource withAttribute(String key, AttributeValue value) {
        return new Resource(attributes.with(key, value), droppedAttributesCount);
    }
}
