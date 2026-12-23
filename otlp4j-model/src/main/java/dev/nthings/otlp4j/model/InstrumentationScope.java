package dev.nthings.otlp4j.model;

import java.util.Objects;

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
        return new InstrumentationScope(name, version, attributes.with(key, value), droppedAttributesCount);
    }
}
