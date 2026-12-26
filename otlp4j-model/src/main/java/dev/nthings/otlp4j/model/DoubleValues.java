package dev.nthings.otlp4j.model;

import java.util.AbstractList;
import java.util.Arrays;
import java.util.Collection;
import java.util.RandomAccess;
import java.util.stream.DoubleStream;

/// An immutable list of `double` numbers, which takes eight bytes for each of them.
///
/// [#getDouble(int)] and [#streamDoubles()] read it without boxing. It equals any list of the same numbers.
public final class DoubleValues extends AbstractList<Double> implements RandomAccess {

    private static final double[] NONE = {};
    private static final DoubleValues EMPTY = new DoubleValues(NONE);

    private final double[] values;

    private DoubleValues(double[] values) {
        this.values = values;
    }

    /// A list of these numbers. Copies the array.
    public static DoubleValues of(double... values) {
        return values.length == 0 ? EMPTY : new DoubleValues(values.clone());
    }

    /// A list of these numbers, which is `values` itself when that is one already.
    public static DoubleValues copyOf(Collection<Double> values) {
        if (values instanceof DoubleValues same) {
            return same;
        }
        var copy = builder(values.size());
        for (double value : values) {
            copy.add(value);
        }
        return copy.build();
    }

    /// @param expectedSize how many numbers there will probably be. When it is right, nothing is copied
    public static Builder builder(int expectedSize) {
        return new Builder(expectedSize);
    }

    public double getDouble(int index) {
        return values[index];
    }

    @Override
    public Double get(int index) {
        return values[index];
    }

    @Override
    public int size() {
        return values.length;
    }

    public DoubleStream streamDoubles() {
        return Arrays.stream(values);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof DoubleValues other ? Arrays.equals(values, other.values) : super.equals(o);
    }

    @Override
    public int hashCode() {
        // Defined to be the hash code of a list of the boxed numbers.
        return Arrays.hashCode(values);
    }

    /// Collects numbers. It can be used for a single list.
    public static final class Builder {

        private double[] values;
        private int size;

        private Builder(int expectedSize) {
            values = expectedSize == 0 ? NONE : new double[expectedSize];
        }

        public Builder add(double value) {
            if (size == values.length) {
                values = Arrays.copyOf(values, Math.max(8, 2 * size));
            }
            values[size++] = value;
            return this;
        }

        public DoubleValues build() {
            if (size == 0) {
                return EMPTY;
            }
            var result = new DoubleValues(size == values.length ? values : Arrays.copyOf(values, size));
            // The array belongs to the list now.
            values = NONE;
            size = 0;
            return result;
        }
    }
}
