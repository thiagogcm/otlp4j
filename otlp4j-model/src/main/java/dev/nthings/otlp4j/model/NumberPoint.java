package dev.nthings.otlp4j.model;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/// A data point of a [Metric.Gauge] or [Metric.Sum].
///
/// Its value is an integer or a double. [#longValue()] and [#doubleValue()] read either.
///
/// @param type what the value is
/// @param bits the integer, the double as [Double#doubleToRawLongBits], or 0 when there is no value
public record NumberPoint(
        Attributes attributes,
        long startEpochNanos,
        long epochNanos,
        NumberType type,
        long bits,
        int flags,
        List<Exemplar> exemplars) {

    public NumberPoint {
        Objects.requireNonNull(attributes, "attributes");
        Objects.requireNonNull(type, "type");
        NumberType.check(type, bits);
        exemplars = List.copyOf(exemplars);
    }

    /// A point without a start time.
    public static NumberPoint of(Attributes attributes, long epochNanos, long value) {
        return of(attributes, 0L, epochNanos, value);
    }

    /// A point without a start time.
    public static NumberPoint of(Attributes attributes, long epochNanos, double value) {
        return of(attributes, 0L, epochNanos, value);
    }

    public static NumberPoint of(Attributes attributes, long startEpochNanos, long epochNanos, long value) {
        return new NumberPoint(attributes, startEpochNanos, epochNanos, NumberType.LONG, value, 0, List.of());
    }

    public static NumberPoint of(Attributes attributes, long startEpochNanos, long epochNanos, double value) {
        return new NumberPoint(attributes, startEpochNanos, epochNanos, NumberType.DOUBLE,
                Double.doubleToRawLongBits(value), 0, List.of());
    }

    /// The value as an integer. A double is cast to one, and a missing value is 0.
    public long longValue() {
        return type.longValue(bits);
    }

    /// The value as a double. An integer is cast to one, and a missing value is 0.
    public double doubleValue() {
        return type.doubleValue(bits);
    }

    public Instant startTime() {
        return EpochNanos.toInstant(startEpochNanos);
    }

    public Instant time() {
        return EpochNanos.toInstant(epochNanos);
    }

    @Override
    public String toString() {
        return "NumberPoint[attributes=" + attributes + ", startEpochNanos=" + startEpochNanos + ", epochNanos="
                + epochNanos + ", value=" + type.text(bits) + ", flags=" + flags + ", exemplars=" + exemplars + "]";
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        var builder = new Builder()
                .attributes(attributes)
                .startEpochNanos(startEpochNanos)
                .epochNanos(epochNanos)
                .flags(flags)
                .exemplars(exemplars);
        builder.type = type;
        builder.bits = bits;
        return builder;
    }

    /// Builds a point, which has no value unless one is set.
    public static final class Builder {

        private Attributes attributes = Attributes.empty();
        private long startEpochNanos;
        private long epochNanos;
        private NumberType type = NumberType.NONE;
        private long bits;
        private int flags;
        private List<Exemplar> exemplars = List.of();

        private Builder() {}

        public Builder attributes(Attributes attributes) {
            this.attributes = attributes;
            return this;
        }

        public Builder startTime(Instant start) {
            return startEpochNanos(EpochNanos.of(start));
        }

        public Builder time(Instant time) {
            return epochNanos(EpochNanos.of(time));
        }

        public Builder startEpochNanos(long startEpochNanos) {
            this.startEpochNanos = startEpochNanos;
            return this;
        }

        public Builder epochNanos(long epochNanos) {
            this.epochNanos = epochNanos;
            return this;
        }

        public Builder longValue(long value) {
            type = NumberType.LONG;
            bits = value;
            return this;
        }

        public Builder doubleValue(double value) {
            type = NumberType.DOUBLE;
            bits = Double.doubleToRawLongBits(value);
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

        public NumberPoint build() {
            return new NumberPoint(attributes, startEpochNanos, epochNanos, type, bits, flags, exemplars);
        }
    }
}
