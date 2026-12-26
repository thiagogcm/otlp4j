package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.FIXED32;
import static dev.nthings.otlp4j.codec.WireType.FIXED64;
import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;

/// Reads and writes the message of a [Span].
final class SpanCodec {

    private static final int TRACE_ID = 1 << 3 | LENGTH_DELIMITED;
    private static final int SPAN_ID = 2 << 3 | LENGTH_DELIMITED;
    private static final int TRACE_STATE = 3 << 3 | LENGTH_DELIMITED;
    private static final int PARENT_SPAN_ID = 4 << 3 | LENGTH_DELIMITED;
    private static final int NAME = 5 << 3 | LENGTH_DELIMITED;
    private static final int KIND = 6 << 3 | VARINT;
    private static final int START_TIME = 7 << 3 | FIXED64;
    private static final int END_TIME = 8 << 3 | FIXED64;
    private static final int ATTRIBUTES = 9 << 3 | LENGTH_DELIMITED;
    private static final int DROPPED_ATTRIBUTES_COUNT = 10 << 3 | VARINT;
    private static final int EVENTS = 11 << 3 | LENGTH_DELIMITED;
    private static final int DROPPED_EVENTS_COUNT = 12 << 3 | VARINT;
    private static final int LINKS = 13 << 3 | LENGTH_DELIMITED;
    private static final int DROPPED_LINKS_COUNT = 14 << 3 | VARINT;
    private static final int STATUS = 15 << 3 | LENGTH_DELIMITED;
    private static final int FLAGS = 16 << 3 | FIXED32;
    private static final int TYPE = 17 << 3 | LENGTH_DELIMITED;

    private SpanCodec() {}

    static Span read(WireReader in) {
        var traceId = TraceId.NONE;
        var spanId = SpanId.NONE;
        var parentSpanId = SpanId.NONE;
        var traceState = "";
        var flags = 0;
        var name = "";
        var type = "";
        var kind = 0;
        var startTime = 0L;
        var endTime = 0L;
        var attributes = Attributes.builder();
        var droppedAttributesCount = 0;
        List<Span.Event> events = null;
        var droppedEventsCount = 0;
        List<Span.Link> links = null;
        var droppedLinksCount = 0;
        var status = Span.Status.UNSET;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case TRACE_ID -> traceId = in.traceId();
                case SPAN_ID -> spanId = in.spanId();
                case PARENT_SPAN_ID -> parentSpanId = in.spanId();
                case TRACE_STATE -> traceState = in.string();
                case FLAGS -> flags = in.fixed32();
                case NAME -> name = in.key();
                case TYPE -> type = in.key();
                case KIND -> kind = in.varint32();
                case START_TIME -> startTime = in.fixed64();
                case END_TIME -> endTime = in.fixed64();
                case ATTRIBUTES -> AttributeReader.attribute(in, attributes);
                case DROPPED_ATTRIBUTES_COUNT -> droppedAttributesCount = in.varint32();
                case EVENTS -> events = append(events, Event.read(in));
                case DROPPED_EVENTS_COUNT -> droppedEventsCount = in.varint32();
                case LINKS -> links = append(links, Link.read(in));
                case DROPPED_LINKS_COUNT -> droppedLinksCount = in.varint32();
                case STATUS -> status = Status.read(in);
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new Span(
                traceId,
                spanId,
                parentSpanId,
                traceState,
                flags,
                name,
                type,
                Span.Kind.fromNumber(kind),
                startTime,
                endTime,
                attributes.build(),
                droppedAttributesCount,
                events == null ? List.of() : events,
                droppedEventsCount,
                links == null ? List.of() : links,
                droppedLinksCount,
                status);
    }

    /// Most spans have neither events nor links, so there is no list until there is an element for it.
    private static <E> List<E> append(@Nullable List<E> list, E element) {
        var result = list == null ? new ArrayList<E>() : list;
        result.add(element);
        return result;
    }

    static void write(WireWriter out, Span span) {
        out.string(TYPE, span.type());
        out.fixed32(FLAGS, span.flags());
        Status.write(out, span.status());
        out.uint32(DROPPED_LINKS_COUNT, span.droppedLinksCount());
        for (var i = span.links().size() - 1; i >= 0; i--) {
            Link.write(out, span.links().get(i));
        }
        out.uint32(DROPPED_EVENTS_COUNT, span.droppedEventsCount());
        for (var i = span.events().size() - 1; i >= 0; i--) {
            Event.write(out, span.events().get(i));
        }
        out.uint32(DROPPED_ATTRIBUTES_COUNT, span.droppedAttributesCount());
        AttributeWriter.attributes(out, ATTRIBUTES, span.attributes());
        out.fixed64(END_TIME, span.endEpochNanos());
        out.fixed64(START_TIME, span.startEpochNanos());
        out.varint(KIND, span.kind().number());
        out.string(NAME, span.name());
        out.spanId(PARENT_SPAN_ID, span.parentSpanId());
        out.string(TRACE_STATE, span.traceState());
        out.spanId(SPAN_ID, span.spanId());
        out.traceId(TRACE_ID, span.traceId());
    }

    private static final class Event {

        private static final int TIME = 1 << 3 | FIXED64;
        private static final int NAME = 2 << 3 | LENGTH_DELIMITED;
        private static final int ATTRIBUTES = 3 << 3 | LENGTH_DELIMITED;
        private static final int DROPPED_ATTRIBUTES_COUNT = 4 << 3 | VARINT;

        static Span.Event read(WireReader in) {
            var time = 0L;
            var name = "";
            var attributes = Attributes.builder();
            var droppedAttributesCount = 0;
            var outer = in.enter();
            for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                switch (tag) {
                    case TIME -> time = in.fixed64();
                    case NAME -> name = in.key();
                    case ATTRIBUTES -> AttributeReader.attribute(in, attributes);
                    case DROPPED_ATTRIBUTES_COUNT -> droppedAttributesCount = in.varint32();
                    default -> in.skip(tag);
                }
            }
            in.leave(outer);
            return new Span.Event(time, name, attributes.build(), droppedAttributesCount);
        }

        static void write(WireWriter out, Span.Event event) {
            var before = out.size();
            out.uint32(DROPPED_ATTRIBUTES_COUNT, event.droppedAttributesCount());
            AttributeWriter.attributes(out, ATTRIBUTES, event.attributes());
            out.string(NAME, event.name());
            out.fixed64(TIME, event.epochNanos());
            out.message(EVENTS, before);
        }
    }

    private static final class Link {

        private static final int TRACE_ID = 1 << 3 | LENGTH_DELIMITED;
        private static final int SPAN_ID = 2 << 3 | LENGTH_DELIMITED;
        private static final int TRACE_STATE = 3 << 3 | LENGTH_DELIMITED;
        private static final int ATTRIBUTES = 4 << 3 | LENGTH_DELIMITED;
        private static final int DROPPED_ATTRIBUTES_COUNT = 5 << 3 | VARINT;
        private static final int FLAGS = 6 << 3 | FIXED32;

        static Span.Link read(WireReader in) {
            var traceId = TraceId.NONE;
            var spanId = SpanId.NONE;
            var traceState = "";
            var attributes = Attributes.builder();
            var droppedAttributesCount = 0;
            var flags = 0;
            var outer = in.enter();
            for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                switch (tag) {
                    case TRACE_ID -> traceId = in.traceId();
                    case SPAN_ID -> spanId = in.spanId();
                    case TRACE_STATE -> traceState = in.string();
                    case ATTRIBUTES -> AttributeReader.attribute(in, attributes);
                    case DROPPED_ATTRIBUTES_COUNT -> droppedAttributesCount = in.varint32();
                    case FLAGS -> flags = in.fixed32();
                    default -> in.skip(tag);
                }
            }
            in.leave(outer);
            return new Span.Link(traceId, spanId, traceState, attributes.build(), droppedAttributesCount, flags);
        }

        static void write(WireWriter out, Span.Link link) {
            var before = out.size();
            out.fixed32(FLAGS, link.flags());
            out.uint32(DROPPED_ATTRIBUTES_COUNT, link.droppedAttributesCount());
            AttributeWriter.attributes(out, ATTRIBUTES, link.attributes());
            out.string(TRACE_STATE, link.traceState());
            out.spanId(SPAN_ID, link.spanId());
            out.traceId(TRACE_ID, link.traceId());
            out.message(LINKS, before);
        }
    }

    private static final class Status {

        private static final int MESSAGE = 2 << 3 | LENGTH_DELIMITED;
        private static final int CODE = 3 << 3 | VARINT;

        static Span.Status read(WireReader in) {
            var message = "";
            var number = 0;
            var outer = in.enter();
            for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                switch (tag) {
                    case MESSAGE -> message = in.string();
                    case CODE -> number = in.varint32();
                    default -> in.skip(tag);
                }
            }
            in.leave(outer);
            var code = Span.Status.Code.fromNumber(number);
            if (message.isEmpty() && code != Span.Status.Code.ERROR) {
                return code == Span.Status.Code.OK ? Span.Status.OK : Span.Status.UNSET;
            }
            return new Span.Status(code, message);
        }

        static void write(WireWriter out, Span.Status status) {
            var before = out.size();
            out.varint(CODE, status.code().number());
            out.string(MESSAGE, status.message());
            out.message(STATUS, before);
        }
    }
}
