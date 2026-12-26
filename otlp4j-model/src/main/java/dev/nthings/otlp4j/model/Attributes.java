package dev.nthings.otlp4j.model;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import org.jspecify.annotations.Nullable;

/// Attributes by key, immutable and in insertion order.
///
/// Two are equal when they have the same values by the same keys, in whichever order.
public final class Attributes {

    /// Up to this many keys are looked through one by one, which takes no memory and is as fast as hashing. With more,
    /// a sender could choose so many keys that looking up each of them would take forever.
    private static final int MAX_WITHOUT_INDEX = 32;

    private static final Object[] NO_ENTRIES = {};

    private static final Attributes EMPTY = new Attributes(NO_ENTRIES, null);

    /// Every key, each with its value behind it. The array is as long as they need, and never changes.
    private final Object[] entries;

    /// Where each key is in `entries`, or null when there are so few that it is not worth it.
    private final @Nullable Map<String, Integer> index;

    /// Zero until it is worked out. Threads that race for it work out the same.
    private int hash;

    private Attributes(Object[] entries, @Nullable Map<String, Integer> index) {
        this.entries = entries;
        this.index = index;
    }

    public static Attributes empty() {
        return EMPTY;
    }

    public static Attributes of(Map<String, AttributeValue> values) {
        Objects.requireNonNull(values, "values");
        return new Builder().putAll(values).build();
    }

    /// One attribute. [#with(String, String)] adds more.
    public static Attributes of(String key, String value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        return new Attributes(new Object[] {key, AttributeValue.of(value)}, null);
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder().putAll(this);
    }

    /// A copy in which `key` has this value.
    public Attributes with(String key, AttributeValue value) {
        return toBuilder().put(key, value).build();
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
        var at = find(key);
        if (at < 0) {
            return this;
        }
        if (size() == 1) {
            return EMPTY;
        }
        var rest = Arrays.copyOf(entries, entries.length - 2);
        System.arraycopy(entries, at + 2, rest, at, rest.length - at);
        return new Attributes(rest, index(rest, rest.length));
    }

    public @Nullable AttributeValue get(String key) {
        var at = find(key);
        return at < 0 ? null : (AttributeValue) entries[at + 1];
    }

    /// The value of `key` if it is a string, otherwise null.
    public @Nullable String getString(String key) {
        return get(key) instanceof AttributeValue.StringValue s ? s.value() : null;
    }

    public boolean contains(String key) {
        return find(key) >= 0;
    }

    private int find(String key) {
        return find(entries, entries.length, index, key);
    }

    private static int find(Object[] entries, int end, @Nullable Map<String, Integer> index, String key) {
        if (index != null) {
            return index.getOrDefault(key, -1);
        }
        for (var i = 0; i < end; i += 2) {
            if (entries[i].equals(key)) {
                return i;
            }
        }
        return -1;
    }

    private static @Nullable Map<String, Integer> index(Object[] entries, int end) {
        if (end <= 2 * MAX_WITHOUT_INDEX) {
            return null;
        }
        var index = HashMap.<String, Integer>newHashMap(end / 2);
        for (var i = 0; i < end; i += 2) {
            index.put((String) entries[i], i);
        }
        return index;
    }

    /// The key at a position, from 0 up to [#size()]. Together with [#value(int)] it goes through the attributes
    /// without creating anything.
    public String key(int position) {
        return (String) entries[2 * position];
    }

    /// The value at a position, as [#key(int)].
    public AttributeValue value(int position) {
        return (AttributeValue) entries[2 * position + 1];
    }

    /// Calls `action` with every key and its value, in insertion order.
    public void forEach(BiConsumer<? super String, ? super AttributeValue> action) {
        for (var i = 0; i < size(); i++) {
            action.accept(key(i), value(i));
        }
    }

    public Set<String> keys() {
        return asMap().keySet();
    }

    /// An unmodifiable view, in insertion order.
    public Map<String, AttributeValue> asMap() {
        return new View();
    }

    public int size() {
        return entries.length / 2;
    }

    public boolean isEmpty() {
        return entries.length == 0;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Attributes other) || entries.length != other.entries.length
                || hash != 0 && other.hash != 0 && hash != other.hash) {
            return false;
        }
        for (var i = 0; i < entries.length; i += 2) {
            // The order is mostly the same.
            var at = entries[i].equals(other.entries[i]) ? i : other.find((String) entries[i]);
            if (at < 0 || !entries[i + 1].equals(other.entries[at + 1])) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        var known = hash;
        if (known == 0) {
            for (var i = 0; i < entries.length; i += 2) {
                // A sum, because the order does not matter.
                known += entries[i].hashCode() ^ entries[i + 1].hashCode();
            }
            hash = known;
        }
        return known;
    }

    @Override
    public String toString() {
        return "Attributes" + asMap();
    }

    private final class View extends AbstractMap<String, AttributeValue> {

        @Override
        public int size() {
            return Attributes.this.size();
        }

        @Override
        public boolean containsKey(Object key) {
            return key instanceof String string && contains(string);
        }

        @Override
        public @Nullable AttributeValue get(Object key) {
            return key instanceof String string ? Attributes.this.get(string) : null;
        }

        @Override
        public void forEach(BiConsumer<? super String, ? super AttributeValue> action) {
            Attributes.this.forEach(action);
        }

        @Override
        public Set<Entry<String, AttributeValue>> entrySet() {
            return new AbstractSet<>() {
                @Override
                public int size() {
                    return Attributes.this.size();
                }

                @Override
                public Iterator<Entry<String, AttributeValue>> iterator() {
                    return new Entries();
                }
            };
        }
    }

    private final class Entries implements Iterator<Map.Entry<String, AttributeValue>> {

        private int next;

        @Override
        public boolean hasNext() {
            return next < size();
        }

        @Override
        public Map.Entry<String, AttributeValue> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            var entry = Map.entry(key(next), value(next));
            next++;
            return entry;
        }
    }

    public static final class Builder {

        private static final int INITIAL_LENGTH = 16;

        private Object[] entries = NO_ENTRIES;
        private int end;
        private @Nullable Map<String, Integer> index;

        /// Whether attributes use `entries` and `index`, so that they must not be changed.
        private boolean shared = true;

        private Builder() {}

        /// Sets the value of `key`. One that has a value already keeps its place.
        public Builder put(String key, AttributeValue value) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(value, "value");
            var at = find(entries, end, index, key);
            if (at >= 0) {
                own(end);
                entries[at + 1] = value;
            } else {
                add(key, value);
            }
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
            if (end == 0) {
                entries = other.entries;
                end = entries.length;
                index = other.index;
                shared = true;
            } else {
                other.forEach(this::put);
            }
            return this;
        }

        public Builder putAll(Map<String, AttributeValue> map) {
            if (map.isEmpty()) {
                return this;
            }
            own(end + 2 * map.size());
            map.forEach(this::put);
            return this;
        }

        private void add(String key, AttributeValue value) {
            own(end + 2);
            entries[end] = key;
            entries[end + 1] = value;
            if (index != null) {
                index.put(key, end);
            }
            end += 2;
            if (index == null) {
                index = index(entries, end);
            }
        }

        /// Makes sure that `entries` can be changed and has room for `length` elements.
        private void own(int length) {
            if (shared) {
                entries = Arrays.copyOf(entries, end == 0 && length <= INITIAL_LENGTH ? INITIAL_LENGTH : length);
                index = index == null ? null : new HashMap<>(index);
                shared = false;
            } else if (length > entries.length) {
                entries = Arrays.copyOf(entries, Math.max(length, 2 * entries.length));
            }
        }

        /// The attributes so far. More can be added to the builder afterwards.
        public Attributes build() {
            if (end == 0) {
                return EMPTY;
            }
            if (end < entries.length) {
                entries = Arrays.copyOf(entries, end);
            }
            shared = true;
            return new Attributes(entries, index);
        }
    }
}
