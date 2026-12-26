package dev.nthings.otlp4j.model;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/// Attributes by key, immutable and in insertion order.
public final class Attributes {

    private static final Attributes EMPTY = new Attributes(Collections.emptyMap());

    private final Map<String, AttributeValue> values;

    /// Zero until it is worked out. Threads that race for it work out the same.
    private int hash;

    private Attributes(Map<String, AttributeValue> values) {
        this.values = values;
    }

    public static Attributes empty() {
        return EMPTY;
    }

    public static Attributes of(Map<String, AttributeValue> values) {
        Objects.requireNonNull(values, "values");
        if (values.isEmpty()) {
            return EMPTY;
        }
        return new Attributes(Collections.unmodifiableMap(new LinkedHashMap<>(values)));
    }

    /// One attribute. [#with(String, String)] adds more.
    public static Attributes of(String key, String value) {
        return EMPTY.with(key, value);
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder().putAll(this);
    }

    /// A copy in which `key` has this value.
    public Attributes with(String key, AttributeValue value) {
        var copy = new LinkedHashMap<>(values);
        copy.put(key, value);
        return new Attributes(Collections.unmodifiableMap(copy));
    }

    public Attributes with(String key, String value) {
        return with(key, AttributeValue.of(value));
    }

    public Attributes with(String key, long value) {
        return with(key, AttributeValue.of(value));
    }

    public Attributes with(String key, double value) {
        return with(key, AttributeValue.of(value));
    }

    public Attributes with(String key, boolean value) {
        return with(key, AttributeValue.of(value));
    }

    /// A copy in which `key` has this value if it had one before, and these attributes otherwise. It masks a value
    /// without adding it where there was none.
    public Attributes replace(String key, AttributeValue value) {
        return contains(key) ? with(key, value) : this;
    }

    /// As [#replace(String, AttributeValue)], with a string.
    public Attributes replace(String key, String value) {
        return replace(key, AttributeValue.of(value));
    }

    /// A copy without `key`, or these attributes if they do not have it.
    public Attributes without(String key) {
        if (!contains(key)) {
            return this;
        }
        var copy = new LinkedHashMap<>(values);
        copy.remove(key);
        return copy.isEmpty() ? EMPTY : new Attributes(Collections.unmodifiableMap(copy));
    }

    public @Nullable AttributeValue get(String key) {
        return values.get(key);
    }

    /// The value of `key` if it is a string, otherwise null.
    public @Nullable String getString(String key) {
        return values.get(key) instanceof AttributeValue.StringValue s ? s.value() : null;
    }

    public boolean contains(String key) {
        return values.containsKey(key);
    }

    public Set<String> keys() {
        return values.keySet();
    }

    /// An unmodifiable view, in insertion order.
    public Map<String, AttributeValue> asMap() {
        return values;
    }

    public int size() {
        return values.size();
    }

    public boolean isEmpty() {
        return values.isEmpty();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Attributes other && values.equals(other.values);
    }

    @Override
    public int hashCode() {
        var known = hash;
        if (known == 0) {
            known = values.hashCode();
            hash = known;
        }
        return known;
    }

    @Override
    public String toString() {
        return "Attributes" + values;
    }

    public static final class Builder {
        private final Map<String, AttributeValue> values = new LinkedHashMap<>();

        private Builder() {}

        public Builder put(String key, AttributeValue value) {
            values.put(key, value);
            return this;
        }

        public Builder put(String key, String value) {
            return put(key, AttributeValue.of(value));
        }

        public Builder put(String key, long value) {
            return put(key, AttributeValue.of(value));
        }

        public Builder put(String key, double value) {
            return put(key, AttributeValue.of(value));
        }

        public Builder put(String key, boolean value) {
            return put(key, AttributeValue.of(value));
        }

        public Builder putAll(Attributes other) {
            values.putAll(other.values);
            return this;
        }

        public Builder putAll(Map<String, AttributeValue> map) {
            values.putAll(map);
            return this;
        }

        public Attributes build() {
            return Attributes.of(values);
        }
    }
}
