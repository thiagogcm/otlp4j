package dev.nthings.otlp4j.model;

import java.util.AbstractList;
import java.util.Arrays;
import java.util.Collection;
import java.util.RandomAccess;
import java.util.stream.LongStream;

/// An immutable list of `long` numbers, which takes eight bytes for each of them.
///
/// [#getLong(int)] and [#streamLongs()] read it without boxing. It equals any list of the same numbers.
public final class LongValues extends AbstractList<Long> implements RandomAccess {

    private static final long[] NONE = {};
    private static final LongValues EMPTY = new LongValues(NONE);

    private final long[] values;

    private LongValues(long[] values) {
        this.values = values;
    }

    /// A list of these numbers. Copies the array.
    public static LongValues of(long... values) {
        return values.length == 0 ? EMPTY : new LongValues(values.clone());
    }

    /// A list of these numbers, which is `values` itself when that is one already.
    public static LongValues copyOf(Collection<Long> values) {
        if (values instanceof LongValues same) {
            return same;
        }
        var copy = builder(values.size());
        for (long value : values) {
            copy.add(value);
        }
        return copy.build();
    }

    /// @param expectedSize how many numbers there will probably be. When it is right, nothing is copied
    public static Builder builder(int expectedSize) {
        return new Builder(expectedSize);
    }

    public long getLong(int index) {
        return values[index];
    }

    @Override
    public Long get(int index) {
        return values[index];
    }

    @Override
    public int size() {
        return values.length;
    }

    public LongStream streamLongs() {
        return Arrays.stream(values);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof LongValues other ? Arrays.equals(values, other.values) : super.equals(o);
    }

    @Override
    public int hashCode() {
        // Defined to be the hash code of a list of the boxed numbers.
        return Arrays.hashCode(values);
    }

    /// Collects numbers. It can be used for a single list.
    public static final class Builder {

        private long[] values;
        private int size;

        private Builder(int expectedSize) {
            values = expectedSize == 0 ? NONE : new long[expectedSize];
        }

        public Builder add(long value) {
            if (size == values.length) {
                values = Arrays.copyOf(values, Math.max(8, 2 * size));
            }
            values[size++] = value;
            return this;
        }

        public LongValues build() {
            if (size == 0) {
                return EMPTY;
            }
            var result = new LongValues(size == values.length ? values : Arrays.copyOf(values, size));
            // The array belongs to the list now.
            values = NONE;
            size = 0;
            return result;
        }
    }
}
