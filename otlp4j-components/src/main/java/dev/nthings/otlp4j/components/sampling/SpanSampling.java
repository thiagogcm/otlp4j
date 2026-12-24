package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.util.HexFormat;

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
        return randomness(trace.spans().getFirst());
    }

    private static long randomness(Span span, OtelTraceState state) {
        var digits = state.randomness() != null ? state.randomness() : span.traceId();
        return digits.isEmpty() ? ALWAYS_KEPT : lastBits(digits);
    }

    private static long lastBits(String digits) {
        return HexFormat.fromHexDigitsToLong(digits, digits.length() - OtelTraceState.MAX_DIGITS, digits.length());
    }

    /// Records in a span that `threshold` kept it, for the backend to estimate how many spans it stands for.
    ///
    /// A span that was sampled before with a higher threshold keeps that one, unless it would have rejected the span and
    /// so cannot be right. One that no threshold can reject stands for itself alone and stays as it is.
    static Span mark(Span span, Threshold threshold) {
        var state = OtelTraceState.parse(span.traceState());
        var randomness = randomness(span, state);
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
        return span.toBuilder().traceState(state.withThreshold(applied).toString()).build();
    }
}
