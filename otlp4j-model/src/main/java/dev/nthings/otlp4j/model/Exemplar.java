package dev.nthings.otlp4j.model;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/// A single measurement behind a metric data point, with the span in which it was recorded.
///
/// `filteredAttributes` holds the attributes that the aggregation dropped from the series. The ids are empty when the
/// measurement was not made in a sampled trace. `value` is null when the sender set neither an integer nor a double.
public record Exemplar(
        Attributes filteredAttributes,
        long epochNanos,
        NumberPoint.@Nullable Value value,
        String spanId,
        String traceId) {

    public Exemplar {
        Objects.requireNonNull(filteredAttributes, "filteredAttributes");
        spanId = Ids.spanId(spanId);
        traceId = Ids.traceId(traceId);
    }

    /// An exemplar without a span.
    public static Exemplar of(Attributes filteredAttributes, long epochNanos, NumberPoint.@Nullable Value value) {
        return new Exemplar(filteredAttributes, epochNanos, value, "", "");
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder()
                .filteredAttributes(filteredAttributes)
                .epochNanos(epochNanos)
                .value(value)
                .spanId(spanId)
                .traceId(traceId);
    }

    public static final class Builder {

        private Attributes filteredAttributes = Attributes.empty();
        private long epochNanos;
        private NumberPoint.@Nullable Value value;
        private String spanId = "";
        private String traceId = "";

        private Builder() {}

        public Builder filteredAttributes(Attributes filteredAttributes) {
            this.filteredAttributes = filteredAttributes;
            return this;
        }

        public Builder epochNanos(long epochNanos) {
            this.epochNanos = epochNanos;
            return this;
        }

        public Builder value(NumberPoint.@Nullable Value value) {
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

        public Builder spanId(String spanId) {
            this.spanId = spanId;
            return this;
        }

        public Builder traceId(String traceId) {
            this.traceId = traceId;
            return this;
        }

        public Exemplar build() {
            return new Exemplar(filteredAttributes, epochNanos, value, spanId, traceId);
        }
    }
}
