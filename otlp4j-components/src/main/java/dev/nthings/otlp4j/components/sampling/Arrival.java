package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.model.TraceId;
import dev.nthings.otlp4j.model.TracesData;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;

/// A request, taken apart into its traces.
///
/// @param fragments what the request holds of each trace, never empty
record Arrival(Request request, List<Fragment> fragments) {

    /// What the fragments of a request have in common.
    ///
    /// @param client      the headers of the client
    /// @param sharedBytes the heap it takes until its last fragment is released
    record Request(ClientMetadata client, List<TraceContext> origins, long sharedBytes) {}

    /// The spans of one trace in one request.
    ///
    /// @param hasRoot whether the root span of the trace is among them
    /// @param bytes   the heap that only they take
    record Fragment(Request request, TraceId trace, boolean hasRoot, TracesData spans, long bytes) {

        int spanCount() {
            return spans.spanCount();
        }
    }

    /// Headers that differ between the requests of one client. With them, no two requests could be delivered together.
    private static final Set<String> HEADERS_OF_ONE_REQUEST =
            Set.of("content-length", "grpc-timeout", "traceparent", "tracestate");

    private static final int FRAGMENT_BYTES = 240;
    private static final int GROUP_BYTES = 160;

    private static final class Part {
        final SpanGroups groups = new SpanGroups();
        final SpanCompactor.Weight weight = new SpanCompactor.Weight();
        boolean hasRoot;

        long bytes() {
            return FRAGMENT_BYTES + GROUP_BYTES * (long) groups.count() + weight.bytes();
        }
    }

    static Arrival of(ConsumeContext context, TracesData data) {
        var compactor = new SpanCompactor();
        var parts = new LinkedHashMap<TraceId, Part>();
        for (var resourceSpans : data.resourceSpans()) {
            var resource = compactor.describe(resourceSpans);
            for (var scopeSpans : resourceSpans.scopeSpans()) {
                var scope = compactor.describe(scopeSpans);
                for (var span : scopeSpans.spans()) {
                    var part = parts.computeIfAbsent(span.traceId(), _ -> new Part());
                    part.groups.like(resource, scope).add(compactor.compact(span, part.weight));
                    part.hasRoot |= span.parentSpanId().isEmpty();
                }
            }
        }
        var headers = new HashMap<>(context.metadata().headers());
        headers.keySet().removeAll(HEADERS_OF_ONE_REQUEST);
        compactor.addHeaders(headers);

        var request = new Request(
                new ClientMetadata(headers), context.origins(), compactor.request().bytes());
        var fragments = new ArrayList<Fragment>(parts.size());
        parts.forEach((trace, part) -> fragments.add(new Fragment(
                request, trace, part.hasRoot, part.groups.toData(), part.bytes())));
        return new Arrival(request, fragments);
    }

    long spanCount() {
        return fragments.stream().mapToLong(Fragment::spanCount).sum();
    }

    long bytes() {
        return request.sharedBytes() + fragments.stream().mapToLong(Fragment::bytes).sum();
    }
}
