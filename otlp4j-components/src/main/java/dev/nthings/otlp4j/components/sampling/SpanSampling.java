package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.util.HexFormat;
import java.util.NoSuchElementException;
import org.jspecify.annotations.Nullable;

/// Applies a [Threshold] to spans.
final class SpanSampling {

    /// Is kept by every threshold.
    private static final long ALWAYS_KEPT = Long.MAX_VALUE;

    private SpanSampling() {}

    /// The number that decides about the trace of a span: the one its trace state carries for this, or else the last 56
    /// bits of the trace id. A span without a trace id is always kept, because nothing tells what belongs with it.
    static long randomness(Span span) {
        return randomness(span, OtelTraceState.parse(span.traceState()));
    }

    /// The number that decides about a trace, which all its spans carry or none does.
    static long randomness(TracesData trace) {
        for (var resource : trace.resourceSpans()) {
            for (var scope : resource.scopeSpans()) {
                if (!scope.spans().isEmpty()) {
                    return randomness(scope.spans().getFirst());
                }
            }
        }
        throw new NoSuchElementException("a trace without spans");
    }

    private static long randomness(Span span, OtelTraceState state) {
        if (state.randomness() != OtelTraceState.NONE) {
            return state.randomness();
        }
        var trace = span.traceId();
        return trace.isEmpty()
                ? ALWAYS_KEPT
                : HexFormat.fromHexDigitsToLong(trace, trace.length() - OtelTraceState.MAX_DIGITS, trace.length());
    }

    /// The span as [#mark] returns it if `threshold` keeps it, otherwise null.
    static @Nullable Span sample(Span span, Threshold threshold) {
        var state = OtelTraceState.parse(span.traceState());
        var randomness = randomness(span, state);
        return threshold.keeps(randomness) ? mark(span, state, randomness, threshold) : null;
    }

    /// Records in a span that `threshold` kept it, for the backend to estimate how many spans it stands for.
    ///
    /// A span that was sampled before with a higher threshold keeps that one, unless it would have rejected the span
    /// and so cannot be right. One that no threshold can reject stands for itself alone and stays as it is.
    static Span mark(Span span, Threshold threshold) {
        var state = OtelTraceState.parse(span.traceState());
        return mark(span, state, randomness(span, state), threshold);
    }

    private static Span mark(Span span, OtelTraceState state, long randomness, Threshold threshold) {
        if (randomness == ALWAYS_KEPT) {
            return span;
        }
        var earlier = state.threshold();
        var credible = earlier != null && earlier.keeps(randomness);
        if (credible ? threshold.value() <= earlier.value() : earlier == null && threshold.equals(Threshold.NONE)) {
            return span;
        }
        // A threshold of zero would claim that nothing upstream was sampled, which is not known.
        var applied = threshold.equals(Threshold.NONE) ? null : threshold;
        return span.withTraceState(state.withThreshold(applied));
    }
}
