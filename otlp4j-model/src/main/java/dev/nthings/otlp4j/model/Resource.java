package dev.nthings.otlp4j.model;

import java.util.Objects;
import java.util.function.UnaryOperator;

/// The entity that produced the telemetry, such as a service, a host or a container.
public record Resource(Attributes attributes, int droppedAttributesCount) {

    public Resource {
        Objects.requireNonNull(attributes, "attributes");
    }

    public static final Resource EMPTY = new Resource(Attributes.empty(), 0);

    public static Resource of(Attributes attributes) {
        return new Resource(attributes, 0);
    }

    /// The resource of a service, by its `service.name`.
    public static Resource ofService(String name) {
        return of(Attributes.of("service.name", name));
    }

    /// A copy whose attribute `key` has this value.
    public Resource withAttribute(String key, AttributeValue value) {
        return mapAttributes(attributes -> attributes.with(key, value));
    }

    /// A copy whose attribute `key` has this value.
    public Resource withAttribute(String key, String value) {
        return withAttribute(key, AttributeValue.of(value));
    }

    /// Replaces the attributes with `mapper`'s result. Returns this resource when they stay the same.
    public Resource mapAttributes(UnaryOperator<Attributes> mapper) {
        var mapped = mapper.apply(attributes);
        return mapped == attributes ? this : new Resource(mapped, droppedAttributesCount);
    }
}
