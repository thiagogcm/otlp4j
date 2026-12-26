package dev.nthings.otlp4j.model;

import java.util.List;
import java.util.Objects;
import java.util.OptionalDouble;

/// A data point of a [Metric.Histogram]. `bucketCounts` must have one more element than `explicitBounds`, or both must
/// be empty when only the count and the sum are known.
public final class HistogramPoint {

    private final Attributes attributes;
    private final long startEpochNanos;
    private final long epochNanos;
    private final long count;
    private final boolean hasSum;
    private final double sum;
    private final LongValues bucketCounts;
    private final DoubleValues explicitBounds;
    private final boolean hasMin;
    private final double min;
    private final boolean hasMax;
    private final double max;
    private final int flags;
    private final List<Exemplar> exemplars;

    private HistogramPoint(Builder builder) {
        attributes = Objects.requireNonNull(builder.attributes, "attributes");
        startEpochNanos = builder.startEpochNanos;
        epochNanos = builder.epochNanos;
        count = builder.count;
        hasSum = builder.hasSum;
        sum = builder.sum;
        bucketCounts = LongValues.copyOf(builder.bucketCounts);
        explicitBounds = DoubleValues.copyOf(builder.explicitBounds);
        hasMin = builder.hasMin;
        min = builder.min;
        hasMax = builder.hasMax;
        max = builder.max;
        flags = builder.flags;
        exemplars = List.copyOf(builder.exemplars);
        if (!(bucketCounts.isEmpty() && explicitBounds.isEmpty())
                && bucketCounts.size() != explicitBounds.size() + 1) {
            throw new IllegalArgumentException(
                    "bucketCounts.size() (" + bucketCounts.size()
                            + ") must equal explicitBounds.size() (" + explicitBounds.size() + ") + 1");
        }
    }

    public Attributes attributes() {
        return attributes;
    }

    public long startEpochNanos() {
        return startEpochNanos;
    }

    public long epochNanos() {
        return epochNanos;
    }

    public long count() {
        return count;
    }

    public OptionalDouble sum() {
        return hasSum ? OptionalDouble.of(sum) : OptionalDouble.empty();
    }

    public LongValues bucketCounts() {
        return bucketCounts;
    }

    public DoubleValues explicitBounds() {
        return explicitBounds;
    }

    public OptionalDouble min() {
        return hasMin ? OptionalDouble.of(min) : OptionalDouble.empty();
    }

    public OptionalDouble max() {
        return hasMax ? OptionalDouble.of(max) : OptionalDouble.empty();
    }

    public int flags() {
        return flags;
    }

    public List<Exemplar> exemplars() {
        return exemplars;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof HistogramPoint other
                && attributes.equals(other.attributes)
                && startEpochNanos == other.startEpochNanos
                && epochNanos == other.epochNanos
                && count == other.count
                && hasSum == other.hasSum
                && Double.compare(sum, other.sum) == 0
                && bucketCounts.equals(other.bucketCounts)
                && explicitBounds.equals(other.explicitBounds)
                && hasMin == other.hasMin
                && Double.compare(min, other.min) == 0
                && hasMax == other.hasMax
                && Double.compare(max, other.max) == 0
                && flags == other.flags
                && exemplars.equals(other.exemplars);
    }

    @Override
    public int hashCode() {
        var result = attributes.hashCode();
        result = 31 * result + Long.hashCode(startEpochNanos);
        result = 31 * result + Long.hashCode(epochNanos);
        result = 31 * result + Long.hashCode(count);
        result = 31 * result + (hasSum ? Double.hashCode(sum) : 0);
        result = 31 * result + bucketCounts.hashCode();
        result = 31 * result + explicitBounds.hashCode();
        result = 31 * result + (hasMin ? Double.hashCode(min) : 0);
        result = 31 * result + (hasMax ? Double.hashCode(max) : 0);
        result = 31 * result + flags;
        result = 31 * result + exemplars.hashCode();
        return result;
    }

    @Override
    public String toString() {
        return "HistogramPoint[attributes=" + attributes
                + ", startEpochNanos=" + startEpochNanos
                + ", epochNanos=" + epochNanos
                + ", count=" + count
                + ", sum=" + sum()
                + ", bucketCounts=" + bucketCounts
                + ", explicitBounds=" + explicitBounds
                + ", min=" + min()
                + ", max=" + max()
                + ", flags=" + flags
                + ", exemplars=" + exemplars + "]";
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        var builder = new Builder()
                .attributes(attributes)
                .startEpochNanos(startEpochNanos)
                .epochNanos(epochNanos)
                .count(count)
                .bucketCounts(bucketCounts)
                .explicitBounds(explicitBounds)
                .flags(flags)
                .exemplars(exemplars);
        builder.hasSum = hasSum;
        builder.sum = sum;
        builder.hasMin = hasMin;
        builder.min = min;
        builder.hasMax = hasMax;
        builder.max = max;
        return builder;
    }

    public static final class Builder {

        private Attributes attributes = Attributes.empty();
        private long startEpochNanos;
        private long epochNanos;
        private long count;
        private boolean hasSum;
        private double sum;
        private List<Long> bucketCounts = LongValues.of();
        private List<Double> explicitBounds = DoubleValues.of();
        private boolean hasMin;
        private double min;
        private boolean hasMax;
        private double max;
        private int flags;
        private List<Exemplar> exemplars = List.of();

        private Builder() {}

        public Builder attributes(Attributes attributes) {
            this.attributes = attributes;
            return this;
        }

        public Builder startEpochNanos(long startEpochNanos) {
            this.startEpochNanos = startEpochNanos;
            return this;
        }

        public Builder epochNanos(long epochNanos) {
            this.epochNanos = epochNanos;
            return this;
        }

        public Builder count(long count) {
            this.count = count;
            return this;
        }

        public Builder sum(double sum) {
            this.sum = sum;
            hasSum = true;
            return this;
        }

        public Builder bucketCounts(List<Long> bucketCounts) {
            this.bucketCounts = LongValues.copyOf(bucketCounts);
            return this;
        }

        public Builder addBucketCount(long bucketCount) {
            bucketCounts = Lists.append(bucketCounts, bucketCount);
            return this;
        }

        public Builder explicitBounds(List<Double> explicitBounds) {
            this.explicitBounds = DoubleValues.copyOf(explicitBounds);
            return this;
        }

        public Builder addExplicitBound(double explicitBound) {
            explicitBounds = Lists.append(explicitBounds, explicitBound);
            return this;
        }

        public Builder min(double min) {
            this.min = min;
            hasMin = true;
            return this;
        }

        public Builder max(double max) {
            this.max = max;
            hasMax = true;
            return this;
        }

        public Builder flags(int flags) {
            this.flags = flags;
            return this;
        }

        public Builder exemplars(List<Exemplar> exemplars) {
            this.exemplars = List.copyOf(exemplars);
            return this;
        }

        public Builder addExemplar(Exemplar exemplar) {
            exemplars = Lists.append(exemplars, exemplar);
            return this;
        }

        public HistogramPoint build() {
            return new HistogramPoint(this);
        }
    }
}
