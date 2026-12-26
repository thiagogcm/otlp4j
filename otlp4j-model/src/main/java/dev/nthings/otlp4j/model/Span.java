package dev.nthings.otlp4j.model;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.UnaryOperator;

/// An operation within a trace.
///
/// `type` names the semantic convention that the span follows, such as `http.client.request`, and is empty when the
/// instrumentation does not set it. It is still in development in OTLP, so it may change.
///
/// The lowest eight of the 32 `flags` are the W3C trace flags.
public record Span(
        TraceId traceId,
        SpanId spanId,
        SpanId parentSpanId,
        String traceState,
        int flags,
        String name,
        String type,
        Kind kind,
        long startEpochNanos,
        long endEpochNanos,
        Attributes attributes,
        int droppedAttributesCount,
        List<Event> events,
        int droppedEventsCount,
        List<Link> links,
        int droppedLinksCount,
        Status status) {

    public Span {
        Objects.requireNonNull(traceId, "traceId");
        Objects.requireNonNull(spanId, "spanId");
        Objects.requireNonNull(parentSpanId, "parentSpanId");
        Objects.requireNonNull(traceState, "traceState");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(attributes, "attributes");
        Objects.requireNonNull(status, "status");
        events = List.copyOf(events);
        links = List.copyOf(links);
    }

    public Instant startTime() {
        return EpochNanos.toInstant(startEpochNanos);
    }

    public Instant endTime() {
        return EpochNanos.toInstant(endEpochNanos);
    }

    /// The time from the start to the end. It is negative when the clock was set back in between.
    public Duration duration() {
        return Duration.ofNanos(endEpochNanos - startEpochNanos);
    }

    /// Replaces the attributes with `mapper`'s result. Returns this span when they stay the same.
    public Span mapAttributes(UnaryOperator<Attributes> mapper) {
        var mapped = mapper.apply(attributes);
        return mapped == attributes ? this : toBuilder().attributes(mapped).build();
    }

    /// This span with another trace state.
    public Span withTraceState(String replacement) {
        return new Span(traceId, spanId, parentSpanId, replacement, flags, name, type, kind, startEpochNanos,
                endEpochNanos, attributes, droppedAttributesCount, events, droppedEventsCount, links, droppedLinksCount,
                status);
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder()
                .traceId(traceId)
                .spanId(spanId)
                .parentSpanId(parentSpanId)
                .traceState(traceState)
                .flags(flags)
                .name(name)
                .type(type)
                .kind(kind)
                .startEpochNanos(startEpochNanos)
                .endEpochNanos(endEpochNanos)
                .attributes(attributes)
                .droppedAttributesCount(droppedAttributesCount)
                .events(events)
                .droppedEventsCount(droppedEventsCount)
                .links(links)
                .droppedLinksCount(droppedLinksCount)
                .status(status);
    }

    public enum Kind {
        UNSPECIFIED(0),
        INTERNAL(1),
        SERVER(2),
        CLIENT(3),
        PRODUCER(4),
        CONSUMER(5);

        private final int number;

        Kind(int number) {
            this.number = number;
        }

        public int number() {
            return number;
        }

        // values() clones its array on every call, and decoding calls this for every item.
        private static final Kind[] VALUES = values();

        /// Resolves a kind from its protocol number, or [#UNSPECIFIED] for an unknown one.
        public static Kind fromNumber(int number) {
            for (var value : VALUES) {
                if (value.number == number) {
                    return value;
                }
            }
            return UNSPECIFIED;
        }
    }

    public record Event(long epochNanos, String name, Attributes attributes, int droppedAttributesCount) {}

    /// A reference to a related span, which may be in another trace.
    public record Link(
            TraceId traceId,
            SpanId spanId,
            String traceState,
            Attributes attributes,
            int droppedAttributesCount,
            int flags) {

        public Link {
            Objects.requireNonNull(traceId, "traceId");
            Objects.requireNonNull(spanId, "spanId");
        }
    }

    public record Status(Code code, String message) {

        public static final Status UNSET = new Status(Code.UNSET, "");
        public static final Status OK = new Status(Code.OK, "");

        public static Status error(String message) {
            return new Status(Code.ERROR, message);
        }

        public enum Code {
            UNSET(0),
            OK(1),
            ERROR(2);

            private final int number;

            Code(int number) {
                this.number = number;
            }

            public int number() {
                return number;
            }

            // values() clones its array on every call, and decoding calls this for every item.
            private static final Code[] VALUES = values();

            /// Resolves a status code from its protocol number, or [#UNSET] for an unknown one.
            public static Code fromNumber(int number) {
                for (var value : VALUES) {
                    if (value.number == number) {
                        return value;
                    }
                }
                return UNSET;
            }
        }
    }

    public static final class Builder {

        private TraceId traceId = TraceId.NONE;
        private SpanId spanId = SpanId.NONE;
        private SpanId parentSpanId = SpanId.NONE;
        private String traceState = "";
        private int flags;
        private String name = "";
        private String type = "";
        private Kind kind = Kind.UNSPECIFIED;
        private long startEpochNanos;
        private long endEpochNanos;
        private Attributes attributes = Attributes.empty();
        private int droppedAttributesCount;
        private final List<Event> events = new ArrayList<>();
        private int droppedEventsCount;
        private final List<Link> links = new ArrayList<>();
        private int droppedLinksCount;
        private Status status = Status.UNSET;

        private Builder() {}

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

        public Builder parentSpanId(SpanId parentSpanId) {
            this.parentSpanId = parentSpanId;
            return this;
        }

        public Builder parentSpanId(String hex) {
            return parentSpanId(SpanId.of(hex));
        }

        public Builder traceState(String traceState) {
            this.traceState = traceState;
            return this;
        }

        public Builder flags(int flags) {
            this.flags = flags;
            return this;
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder type(String type) {
            this.type = type;
            return this;
        }

        public Builder kind(Kind kind) {
            this.kind = kind;
            return this;
        }

        public Builder startTime(Instant start) {
            return startEpochNanos(EpochNanos.of(start));
        }

        public Builder endTime(Instant end) {
            return endEpochNanos(EpochNanos.of(end));
        }

        public Builder startEpochNanos(long startEpochNanos) {
            this.startEpochNanos = startEpochNanos;
            return this;
        }

        public Builder endEpochNanos(long endEpochNanos) {
            this.endEpochNanos = endEpochNanos;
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

        public Builder events(List<Event> events) {
            Objects.requireNonNull(events, "events");
            this.events.clear();
            this.events.addAll(events);
            return this;
        }

        public Builder addEvent(Event event) {
            this.events.add(event);
            return this;
        }

        public Builder droppedEventsCount(int droppedEventsCount) {
            this.droppedEventsCount = droppedEventsCount;
            return this;
        }

        public Builder links(List<Link> links) {
            Objects.requireNonNull(links, "links");
            this.links.clear();
            this.links.addAll(links);
            return this;
        }

        public Builder addLink(Link link) {
            this.links.add(link);
            return this;
        }

        public Builder droppedLinksCount(int droppedLinksCount) {
            this.droppedLinksCount = droppedLinksCount;
            return this;
        }

        public Builder status(Status status) {
            this.status = status;
            return this;
        }

        public Span build() {
            return new Span(
                    traceId,
                    spanId,
                    parentSpanId,
                    traceState,
                    flags,
                    name,
                    type,
                    kind,
                    startEpochNanos,
                    endEpochNanos,
                    attributes,
                    droppedAttributesCount,
                    events,
                    droppedEventsCount,
                    links,
                    droppedLinksCount,
                    status);
        }
    }
}
