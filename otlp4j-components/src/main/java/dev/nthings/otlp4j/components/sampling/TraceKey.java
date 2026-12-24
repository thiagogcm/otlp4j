package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.model.Span;
import java.util.HexFormat;

/// A trace id in a form that takes little memory.
record TraceKey(long high, long low) {

    /// Stands for a missing trace id, and for the one of zeros, which is not valid.
    static final TraceKey NONE = new TraceKey(0, 0);

    static TraceKey of(Span span) {
        var id = span.traceId();
        return id.isEmpty()
                ? NONE
                : new TraceKey(
                        HexFormat.fromHexDigitsToLong(id, 0, 16), HexFormat.fromHexDigitsToLong(id, 16, 32));
    }
}
