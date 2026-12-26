package dev.nthings.otlp4j.model;

import java.util.List;

public record SummaryPoint(
        Attributes attributes,
        long startEpochNanos,
        long epochNanos,
        long count,
        double sum,
        List<Quantile> quantileValues,
        int flags) {

    public SummaryPoint {
        quantileValues = List.copyOf(quantileValues);
    }

    public static SummaryPoint of(
            Attributes attributes,
            long startEpochNanos,
            long epochNanos,
            long count,
            double sum,
            List<Quantile> quantileValues) {
        return new SummaryPoint(attributes, startEpochNanos, epochNanos, count, sum, quantileValues, 0);
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder()
                .attributes(attributes)
                .startEpochNanos(startEpochNanos)
                .epochNanos(epochNanos)
                .count(count)
                .sum(sum)
                .quantileValues(quantileValues)
                .flags(flags);
    }

    public static final class Builder {

        private Attributes attributes = Attributes.empty();
        private long startEpochNanos;
        private long epochNanos;
        private long count;
        private double sum;
        private List<Quantile> quantileValues = List.of();
        private int flags;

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
            return this;
        }

        public Builder quantileValues(List<Quantile> quantileValues) {
            this.quantileValues = List.copyOf(quantileValues);
            return this;
        }

        public Builder addQuantileValue(Quantile quantileValue) {
            quantileValues = Lists.append(quantileValues, quantileValue);
            return this;
        }

        public Builder flags(int flags) {
            this.flags = flags;
            return this;
        }

        public SummaryPoint build() {
            return new SummaryPoint(attributes, startEpochNanos, epochNanos, count, sum, quantileValues, flags);
        }
    }

    /// The value at a given quantile of the distribution.
    public record Quantile(double quantile, double value) {}
}
