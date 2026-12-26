package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/// Makes equal strings of one request one object, and estimates the heap that each of its traces takes.
///
/// Decoding gives every span its own copy of every attribute value, and shares keys and names only as far as a small
/// cache reaches. These strings are most of the heap that a span takes. The estimate assumes a 64-bit JVM with compressed pointers and strings in Latin-1.
final class SpanCompactor {

    /// The heap that something takes.
    static final class Weight {

        private long bytes;

        long bytes() {
            return bytes;
        }

        void add(long bytes) {
            this.bytes += bytes;
        }
    }

    private static final int SPAN_BYTES = 200;
    private static final int GROUP_BYTES = 64;
    private static final int EVENT_BYTES = 40;
    private static final int LINK_BYTES = 104;
    private static final int ATTRIBUTES_BYTES = 40;
    private static final int ENTRY_BYTES = 8;
    /// More attributes than this have an index.
    private static final int MAX_WITHOUT_INDEX = 32;
    private static final int INDEXED_ENTRY_BYTES = 64;
    private static final int HEADER_BYTES = 48;
    private static final int VALUE_BYTES = 24;
    private static final int STRING_BYTES = 44;

    /// A string that is used, and what it counts towards.
    private static final class Use {

        final String string;
        Weight weight;

        Use(String string, Weight weight) {
            this.string = string;
            this.weight = weight;
        }
    }

    private final Map<String, Use> uses = new HashMap<>();
    private final Weight request = new Weight();

    /// What the whole request takes, beside what its traces take alone.
    Weight request() {
        return request;
    }

    /// The resource of a group and what else describes it, without its scopes. All traces of the request share it.
    TracesData.ResourceSpans describe(TracesData.ResourceSpans group) {
        request.add(GROUP_BYTES);
        var resource = group.resource();
        return new TracesData.ResourceSpans(
                new Resource(compact(resource.attributes(), request), resource.droppedAttributesCount()),
                share(group.schemaUrl(), request), List.of());
    }

    /// The scope of a group and what else describes it, without its spans. All traces of the request share it.
    TracesData.ScopeSpans describe(TracesData.ScopeSpans group) {
        request.add(GROUP_BYTES);
        var scope = group.scope();
        return new TracesData.ScopeSpans(
                new InstrumentationScope(share(scope.name(), request), share(scope.version(), request),
                        compact(scope.attributes(), request), scope.droppedAttributesCount()),
                share(group.schemaUrl(), request), List.of());
    }

    Span compact(Span span, Weight trace) {
        trace.add(SPAN_BYTES);
        return span.toBuilder()
                .traceState(share(span.traceState(), trace))
                .name(share(span.name(), trace))
                .type(share(span.type(), trace))
                .attributes(compact(span.attributes(), trace))
                .events(span.events().stream().map(event -> compact(event, trace)).toList())
                .links(span.links().stream().map(link -> compact(link, trace)).toList())
                .status(compact(span.status(), trace))
                .build();
    }

    private Span.Status compact(Span.Status status, Weight trace) {
        return status.message().isEmpty()
                ? status
                : new Span.Status(status.code(), share(status.message(), trace));
    }

    private Span.Event compact(Span.Event event, Weight trace) {
        trace.add(EVENT_BYTES);
        return new Span.Event(event.epochNanos(), share(event.name(), trace), compact(event.attributes(), trace),
                event.droppedAttributesCount());
    }

    private Span.Link compact(Span.Link link, Weight trace) {
        trace.add(LINK_BYTES);
        return new Span.Link(link.traceId(), link.spanId(), share(link.traceState(), trace),
                compact(link.attributes(), trace), link.droppedAttributesCount(), link.flags());
    }

    private Attributes compact(Attributes attributes, Weight weight) {
        if (attributes.isEmpty()) {
            return attributes;
        }
        var size = attributes.size();
        weight.add(ATTRIBUTES_BYTES + size * (size > MAX_WITHOUT_INDEX ? INDEXED_ENTRY_BYTES : ENTRY_BYTES));
        var compacted = Attributes.builder();
        attributes.forEach((key, value) -> compacted.put(share(key, weight), compact(value, weight)));
        return compacted.build();
    }

    private AttributeValue compact(AttributeValue value, Weight weight) {
        weight.add(VALUE_BYTES);
        return switch (value) {
            case AttributeValue.StringValue(var string) -> AttributeValue.of(share(string, weight));
            case AttributeValue.ArrayValue(var values) ->
                    AttributeValue.of(values.stream().map(each -> compact(each, weight)).toList());
            case AttributeValue.KeyValueListValue(var values) -> AttributeValue.of(compact(values, weight));
            case AttributeValue.BytesValue bytes -> {
                weight.add(bytes.length());
                yield bytes;
            }
            case AttributeValue.BoolValue _, AttributeValue.LongValue _, AttributeValue.DoubleValue _,
                    AttributeValue.Empty _ -> value;
        };
    }

    /// The object that stands for all strings equal to `string` in this request. It counts towards the trace that uses
    /// it, or towards the request once a second trace does.
    private String share(String string, Weight weight) {
        if (string.isEmpty()) {
            return "";
        }
        var use = uses.get(string);
        if (use == null) {
            uses.put(string, new Use(string, weight));
            weight.add(STRING_BYTES + string.length());
            return string;
        }
        if (use.weight != weight && use.weight != request) {
            use.weight.add(-(STRING_BYTES + string.length()));
            request.add(STRING_BYTES + string.length());
            use.weight = request;
        }
        return use.string;
    }

    /// Counts headers towards the request.
    void addHeaders(Map<String, List<String>> headers) {
        headers.forEach((name, values) -> {
            request.add(HEADER_BYTES + STRING_BYTES + name.length());
            values.forEach(value -> request.add(STRING_BYTES + value.length()));
        });
    }
}
