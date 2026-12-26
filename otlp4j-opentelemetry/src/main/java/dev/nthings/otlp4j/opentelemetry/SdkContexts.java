package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import io.opentelemetry.api.trace.SpanContext;
import java.util.StringJoiner;

/// Maps what a span context carries.
final class SdkContexts {

    // OTLP keeps the W3C trace flags in the low byte of the span flags. The next two bits say whether it is known
    // that a context is remote, and whether it is.
    private static final int HAS_IS_REMOTE = 0x100;
    private static final int IS_REMOTE = 0x200;

    private SdkContexts() {}

    static TraceId traceId(SpanContext context) {
        return context.isValid() ? TraceId.of(context.getTraceId()) : TraceId.NONE;
    }

    static SpanId spanId(SpanContext context) {
        return context.isValid() ? SpanId.of(context.getSpanId()) : SpanId.NONE;
    }

    static String traceState(SpanContext context) {
        if (context.getTraceState().isEmpty()) {
            return "";
        }
        var text = new StringJoiner(",");
        context.getTraceState().forEach((key, value) -> text.add(key + "=" + value));
        return text.toString();
    }

    static int traceFlags(SpanContext context) {
        return Byte.toUnsignedInt(context.getTraceFlags().asByte());
    }

    /// The flags of a link to `context`.
    static int linkFlags(SpanContext context) {
        return traceFlags(context) | remoteFlags(context);
    }

    /// The flags of a span. Their remote bits describe its parent.
    static int spanFlags(SpanContext span, SpanContext parent) {
        return traceFlags(span) | remoteFlags(parent);
    }

    private static int remoteFlags(SpanContext context) {
        return HAS_IS_REMOTE | (context.isRemote() ? IS_REMOTE : 0);
    }
}
