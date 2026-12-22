package dev.nthings.otlp4j.components.support;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;

/// Payloads for component tests.
public final class TestPayloads {

    private TestPayloads() {}

    public static Payload<TracesData> traces(int spanCount) {
        var spans = new Span[spanCount];
        for (var i = 0; i < spanCount; i++) {
            spans[i] = Fixtures.span("span-" + i, Span.Kind.INTERNAL);
        }
        return Payload.of(SignalDescriptor.TRACES, Fixtures.traceData(spans));
    }
}
