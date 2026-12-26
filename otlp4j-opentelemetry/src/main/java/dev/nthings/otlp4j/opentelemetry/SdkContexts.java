package dev.nthings.otlp4j.opentelemetry;

import io.opentelemetry.api.trace.SpanContext;
import java.util.StringJoiner;

/// Maps what a span context carries.
final class SdkContexts {

    // OTLP keeps the W3C trace flags in the low byte of the span flags. The next two bits say whether it is known
    // that a context is remote, and whether it is.
    private static final long HAS_IS_REMOTE = 0x100;
    private static final long IS_REMOTE = 0x200;

    private SdkContexts() {}

    static String traceId(SpanContext context) {
        return context.isValid() ? context.getTraceId() : "";
    }

    static String spanId(SpanContext context) {
        return context.isValid() ? context.getSpanId() : "";
    }

    static String traceState(SpanContext context) {
        if (context.getTraceState().isEmpty()) {
            return "";
        }
        var text = new StringJoiner(",");
        context.getTraceState().forEach((key, value) -> text.add(key + "=" + value));
        return text.toString();
    }

    static long traceFlags(SpanContext context) {
        return Byte.toUnsignedLong(context.getTraceFlags().asByte());
    }

    /// The flags of a link to `context`.
    static long linkFlags(SpanContext context) {
        return traceFlags(context) | remoteFlags(context);
    }

    /// The flags of a span. Their remote bits describe its parent.
    static long spanFlags(SpanContext span, SpanContext parent) {
        return traceFlags(span) | remoteFlags(parent);
    }

    private static long remoteFlags(SpanContext context) {
        return HAS_IS_REMOTE | (context.isRemote() ? IS_REMOTE : 0);
    }
}
