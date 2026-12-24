package dev.nthings.otlp4j.model;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/// A data point of a [Metric.Gauge] or [Metric.Sum]. `value` is null when the sender set neither an integer nor a
/// double.
public record NumberPoint(
        Attributes attributes,
        long startEpochNanos,
        long epochNanos,
        @Nullable Value value,
        long flags,
        List<Exemplar> exemplars) {

    public NumberPoint {
        flags = Ids.flags(flags);
        exemplars = List.copyOf(exemplars);
    }

    public sealed interface Value permits LongValue, DoubleValue {}

    public record LongValue(long value) implements Value {}

    public record DoubleValue(double value) implements Value {}

    public static Value longValue(long value) {
        return new LongValue(value);
    }

    public static Value doubleValue(double value) {
        return new DoubleValue(value);
    }

    /// A point without a start time.
    public static NumberPoint of(Attributes attributes, long epochNanos, Value value) {
        return of(attributes, 0L, epochNanos, value);
    }

    public static NumberPoint of(Attributes attributes, long startEpochNanos, long epochNanos, Value value) {
        return new NumberPoint(attributes, startEpochNanos, epochNanos, value, 0L, List.of());
    }

    public Instant startTime() {
        return EpochNanos.toInstant(startEpochNanos);
    }

    public Instant time() {
        return EpochNanos.toInstant(epochNanos);
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        Builder builder = new Builder()
                .attributes(attributes)
                .startEpochNanos(startEpochNanos)
                .epochNanos(epochNanos)
                .flags(flags)
                .exemplars(exemplars);
        if (value != null) {
            builder.value(value);
        }
        return builder;
    }

    public static final class Builder {

        private Attributes attributes = Attributes.empty();
        private long startEpochNanos;
        private long epochNanos;
        private @Nullable Value value;
        private long flags;
        private final List<Exemplar> exemplars = new ArrayList<>();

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

        public Builder value(Value value) {
            this.value = value;
            return this;
        }

        public Builder longValue(long value) {
            this.value = NumberPoint.longValue(value);
            return this;
        }

        public Builder doubleValue(double value) {
            this.value = NumberPoint.doubleValue(value);
            return this;
        }

        public Builder flags(long flags) {
            this.flags = flags;
            return this;
        }

        public Builder exemplars(List<Exemplar> exemplars) {
            Objects.requireNonNull(exemplars, "exemplars");
            this.exemplars.clear();
            this.exemplars.addAll(exemplars);
            return this;
        }

        public Builder addExemplar(Exemplar exemplar) {
            this.exemplars.add(exemplar);
            return this;
        }

        public NumberPoint build() {
            return new NumberPoint(attributes, startEpochNanos, epochNanos, value, flags, exemplars);
        }
    }
}
