package dev.nthings.otlp4j.model;

import java.util.List;
import java.util.Objects;
import java.util.OptionalDouble;

/// A data point of a [Metric.ExponentialHistogram], whose bucket bounds follow from `scale`.
public final class ExponentialHistogramPoint {

    private final Attributes attributes;
    private final long startEpochNanos;
    private final long epochNanos;
    private final long count;
    private final boolean hasSum;
    private final double sum;
    private final int scale;
    private final long zeroCount;
    private final Buckets positive;
    private final Buckets negative;
    private final boolean hasMin;
    private final double min;
    private final boolean hasMax;
    private final double max;
    private final double zeroThreshold;
    private final int flags;
    private final List<Exemplar> exemplars;

    private ExponentialHistogramPoint(Builder builder) {
        attributes = Objects.requireNonNull(builder.attributes, "attributes");
        startEpochNanos = builder.startEpochNanos;
        epochNanos = builder.epochNanos;
        count = builder.count;
        hasSum = builder.hasSum;
        sum = builder.sum;
        scale = builder.scale;
        zeroCount = builder.zeroCount;
        positive = builder.positive;
        negative = builder.negative;
        hasMin = builder.hasMin;
        min = builder.min;
        hasMax = builder.hasMax;
        max = builder.max;
        zeroThreshold = builder.zeroThreshold;
        flags = builder.flags;
        exemplars = List.copyOf(builder.exemplars);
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

    public int scale() {
        return scale;
    }

    public long zeroCount() {
        return zeroCount;
    }

    public Buckets positive() {
        return positive;
    }

    public Buckets negative() {
        return negative;
    }

    public OptionalDouble min() {
        return hasMin ? OptionalDouble.of(min) : OptionalDouble.empty();
    }

    public OptionalDouble max() {
        return hasMax ? OptionalDouble.of(max) : OptionalDouble.empty();
    }

    public double zeroThreshold() {
        return zeroThreshold;
    }

    public int flags() {
        return flags;
    }

    public List<Exemplar> exemplars() {
        return exemplars;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof ExponentialHistogramPoint other
                && attributes.equals(other.attributes)
                && startEpochNanos == other.startEpochNanos
                && epochNanos == other.epochNanos
                && count == other.count
                && hasSum == other.hasSum
                && Double.compare(sum, other.sum) == 0
                && scale == other.scale
                && zeroCount == other.zeroCount
                && positive.equals(other.positive)
                && negative.equals(other.negative)
                && hasMin == other.hasMin
                && Double.compare(min, other.min) == 0
                && hasMax == other.hasMax
                && Double.compare(max, other.max) == 0
                && Double.compare(zeroThreshold, other.zeroThreshold) == 0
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
        result = 31 * result + scale;
        result = 31 * result + Long.hashCode(zeroCount);
        result = 31 * result + positive.hashCode();
        result = 31 * result + negative.hashCode();
        result = 31 * result + (hasMin ? Double.hashCode(min) : 0);
        result = 31 * result + (hasMax ? Double.hashCode(max) : 0);
        result = 31 * result + Double.hashCode(zeroThreshold);
        result = 31 * result + flags;
        result = 31 * result + exemplars.hashCode();
        return result;
    }

    @Override
    public String toString() {
        return "ExponentialHistogramPoint[attributes=" + attributes
                + ", startEpochNanos=" + startEpochNanos
                + ", epochNanos=" + epochNanos
                + ", count=" + count
                + ", sum=" + sum()
                + ", scale=" + scale
                + ", zeroCount=" + zeroCount
                + ", positive=" + positive
                + ", negative=" + negative
                + ", min=" + min()
                + ", max=" + max()
                + ", zeroThreshold=" + zeroThreshold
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
                .scale(scale)
                .zeroCount(zeroCount)
                .positive(positive)
                .negative(negative)
                .zeroThreshold(zeroThreshold)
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

    /// The counts of consecutive buckets, the first of which has the index `offset`.
    public record Buckets(int offset, LongValues bucketCounts) {

        public static final Buckets EMPTY = new Buckets(0, LongValues.of());

        public Buckets {
            Objects.requireNonNull(bucketCounts, "bucketCounts");
        }

        public Buckets(int offset, List<Long> bucketCounts) {
            this(offset, LongValues.copyOf(bucketCounts));
        }
    }

    public static final class Builder {

        private Attributes attributes = Attributes.empty();
        private long startEpochNanos;
        private long epochNanos;
        private long count;
        private boolean hasSum;
        private double sum;
        private int scale;
        private long zeroCount;
        private Buckets positive = Buckets.EMPTY;
        private Buckets negative = Buckets.EMPTY;
        private boolean hasMin;
        private double min;
        private boolean hasMax;
        private double max;
        private double zeroThreshold;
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

        public Builder scale(int scale) {
            this.scale = scale;
            return this;
        }

        public Builder zeroCount(long zeroCount) {
            this.zeroCount = zeroCount;
            return this;
        }

        public Builder positive(Buckets positive) {
            this.positive = Objects.requireNonNull(positive, "positive");
            return this;
        }

        public Builder negative(Buckets negative) {
            this.negative = Objects.requireNonNull(negative, "negative");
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

        public Builder zeroThreshold(double zeroThreshold) {
            this.zeroThreshold = zeroThreshold;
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

        public ExponentialHistogramPoint build() {
            return new ExponentialHistogramPoint(this);
        }
    }
}
