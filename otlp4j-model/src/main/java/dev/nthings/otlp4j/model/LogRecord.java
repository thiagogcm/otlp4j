package dev.nthings.otlp4j.model;

import java.time.Instant;
import java.util.Objects;
import java.util.function.UnaryOperator;

public record LogRecord(
        long epochNanos,
        long observedEpochNanos,
        Severity severity,
        String severityText,
        AttributeValue body,
        Attributes attributes,
        int droppedAttributesCount,
        int flags,
        TraceId traceId,
        SpanId spanId,
        String eventName) {

    public LogRecord {
        Objects.requireNonNull(severity, "severity");
        Objects.requireNonNull(severityText, "severityText");
        Objects.requireNonNull(body, "body");
        Objects.requireNonNull(attributes, "attributes");
        Objects.requireNonNull(eventName, "eventName");
        Objects.requireNonNull(traceId, "traceId");
        Objects.requireNonNull(spanId, "spanId");
    }

    /// When the event happened, or the epoch when the sender does not know.
    public Instant time() {
        return EpochNanos.toInstant(epochNanos);
    }

    /// When the event was observed by the collection system.
    public Instant observedTime() {
        return EpochNanos.toInstant(observedEpochNanos);
    }

    /// Replaces the attributes with `mapper`'s result. Returns this log record when they stay the same.
    public LogRecord mapAttributes(UnaryOperator<Attributes> mapper) {
        var mapped = mapper.apply(attributes);
        return mapped == attributes ? this : toBuilder().attributes(mapped).build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder()
                .epochNanos(epochNanos)
                .observedEpochNanos(observedEpochNanos)
                .severity(severity)
                .severityText(severityText)
                .body(body)
                .attributes(attributes)
                .droppedAttributesCount(droppedAttributesCount)
                .flags(flags)
                .traceId(traceId)
                .spanId(spanId)
                .eventName(eventName);
    }

    public enum Severity {
        UNSPECIFIED(0),
        TRACE(1),
        TRACE2(2),
        TRACE3(3),
        TRACE4(4),
        DEBUG(5),
        DEBUG2(6),
        DEBUG3(7),
        DEBUG4(8),
        INFO(9),
        INFO2(10),
        INFO3(11),
        INFO4(12),
        WARN(13),
        WARN2(14),
        WARN3(15),
        WARN4(16),
        ERROR(17),
        ERROR2(18),
        ERROR3(19),
        ERROR4(20),
        FATAL(21),
        FATAL2(22),
        FATAL3(23),
        FATAL4(24);

        private final int number;

        Severity(int number) {
            this.number = number;
        }

        public int number() {
            return number;
        }

        // values() clones its array on every call, and decoding calls this for every item.
        private static final Severity[] VALUES = values();

        /// Resolves a severity from its protocol number, or [#UNSPECIFIED] for an unknown one.
        public static Severity fromNumber(int number) {
            for (var value : VALUES) {
                if (value.number == number) {
                    return value;
                }
            }
            return UNSPECIFIED;
        }
    }

    public static final class Builder {

        private long epochNanos;
        private long observedEpochNanos;
        private Severity severity = Severity.UNSPECIFIED;
        private String severityText = "";
        private AttributeValue body = AttributeValue.empty();
        private Attributes attributes = Attributes.empty();
        private int droppedAttributesCount;
        private int flags;
        private TraceId traceId = TraceId.NONE;
        private SpanId spanId = SpanId.NONE;
        private String eventName = "";

        private Builder() {}

        public Builder time(Instant time) {
            return epochNanos(EpochNanos.of(time));
        }

        public Builder observedTime(Instant time) {
            return observedEpochNanos(EpochNanos.of(time));
        }

        public Builder epochNanos(long epochNanos) {
            this.epochNanos = epochNanos;
            return this;
        }

        public Builder observedEpochNanos(long observedEpochNanos) {
            this.observedEpochNanos = observedEpochNanos;
            return this;
        }

        public Builder severity(Severity severity) {
            this.severity = severity;
            return this;
        }

        public Builder severityText(String severityText) {
            this.severityText = severityText;
            return this;
        }

        public Builder body(AttributeValue body) {
            this.body = body;
            return this;
        }

        public Builder body(String body) {
            this.body = AttributeValue.of(body);
            return this;
        }

        public Builder attributes(Attributes attributes) {
            this.attributes = attributes;
            return this;
        }

        public Builder droppedAttributesCount(int droppedAttributesCount) {
            this.droppedAttributesCount = droppedAttributesCount;
            return this;
        }

        public Builder flags(int flags) {
            this.flags = flags;
            return this;
        }

        public Builder traceId(TraceId traceId) {
            this.traceId = traceId;
            return this;
        }

        public Builder traceId(String hex) {
            return traceId(TraceId.of(hex));
        }

        public Builder spanId(SpanId spanId) {
            this.spanId = spanId;
            return this;
        }

        public Builder spanId(String hex) {
            return spanId(SpanId.of(hex));
        }

        public Builder eventName(String eventName) {
            this.eventName = eventName;
            return this;
        }

        public LogRecord build() {
            return new LogRecord(
                    epochNanos,
                    observedEpochNanos,
                    severity,
                    severityText,
                    body,
                    attributes,
                    droppedAttributesCount,
                    flags,
                    traceId,
                    spanId,
                    eventName);
        }
    }
}
