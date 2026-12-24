package dev.nthings.otlp4j.model;

import java.util.Objects;
import java.util.function.UnaryOperator;

/// The library that produced the telemetry.
public record InstrumentationScope(
        String name, String version, Attributes attributes, int droppedAttributesCount) {

    public InstrumentationScope {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(version, "version");
        Objects.requireNonNull(attributes, "attributes");
    }

    public static final InstrumentationScope EMPTY =
            new InstrumentationScope("", "", Attributes.empty(), 0);

    public static InstrumentationScope of(String name) {
        return new InstrumentationScope(name, "", Attributes.empty(), 0);
    }

    public static InstrumentationScope of(String name, String version) {
        return new InstrumentationScope(name, version, Attributes.empty(), 0);
    }

    /// A copy whose attribute `key` has this value.
    public InstrumentationScope withAttribute(String key, AttributeValue value) {
        return mapAttributes(attributes -> attributes.with(key, value));
    }

    /// A copy whose attribute `key` has this value.
    public InstrumentationScope withAttribute(String key, String value) {
        return withAttribute(key, AttributeValue.of(value));
    }

    /// Replaces the attributes with `mapper`'s result. Returns this scope when they stay the same.
    public InstrumentationScope mapAttributes(UnaryOperator<Attributes> mapper) {
        var mapped = mapper.apply(attributes);
        return mapped == attributes
                ? this
                : new InstrumentationScope(name, version, mapped, droppedAttributesCount);
    }
}
