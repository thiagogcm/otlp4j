package dev.nthings.otlp4j.model;

import java.util.Objects;

/// A single measurement behind a metric data point, with the span in which it was recorded.
///
/// `filteredAttributes` holds the attributes that the aggregation dropped from the series. The ids are missing when the
/// measurement was not made in a sampled trace. [#longValue()] and [#doubleValue()] read the value of either type.
///
/// @param type what the value is
/// @param bits the integer, the double as [Double#doubleToRawLongBits], or 0 when there is no value
public record Exemplar(
        Attributes filteredAttributes,
        long epochNanos,
        NumberType type,
        long bits,
        SpanId spanId,
        TraceId traceId) {

    public Exemplar {
        Objects.requireNonNull(filteredAttributes, "filteredAttributes");
        Objects.requireNonNull(type, "type");
        NumberType.check(type, bits);
        Objects.requireNonNull(spanId, "spanId");
        Objects.requireNonNull(traceId, "traceId");
    }

    /// The value as an integer. A double is cast to one, and a missing value is 0.
    public long longValue() {
        return type.longValue(bits);
    }

    /// The value as a double. An integer is cast to one, and a missing value is 0.
    public double doubleValue() {
        return type.doubleValue(bits);
    }

    @Override
    public String toString() {
        return "Exemplar[filteredAttributes=" + filteredAttributes + ", epochNanos=" + epochNanos + ", value="
                + type.text(bits) + ", spanId=" + spanId + ", traceId=" + traceId + "]";
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        var builder = new Builder()
                .filteredAttributes(filteredAttributes)
                .epochNanos(epochNanos)
                .spanId(spanId)
                .traceId(traceId);
        builder.type = type;
        builder.bits = bits;
        return builder;
    }

    /// Builds an exemplar, which has no value unless one is set.
    public static final class Builder {

        private Attributes filteredAttributes = Attributes.empty();
        private long epochNanos;
        private NumberType type = NumberType.NONE;
        private long bits;
        private SpanId spanId = SpanId.NONE;
        private TraceId traceId = TraceId.NONE;

        private Builder() {}

        public Builder filteredAttributes(Attributes filteredAttributes) {
            this.filteredAttributes = filteredAttributes;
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

        public Builder spanId(SpanId spanId) {
            this.spanId = spanId;
            return this;
        }

        public Builder spanId(String hex) {
            return spanId(SpanId.of(hex));
        }

        public Builder traceId(TraceId traceId) {
            this.traceId = traceId;
            return this;
        }

        public Builder traceId(String hex) {
            return traceId(TraceId.of(hex));
        }

        public Exemplar build() {
            return new Exemplar(filteredAttributes, epochNanos, type, bits, spanId, traceId);
        }
    }
}
