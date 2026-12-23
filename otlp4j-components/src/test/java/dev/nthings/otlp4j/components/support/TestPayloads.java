package dev.nthings.otlp4j.components.support;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.List;
import java.util.Map;

public final class TestPayloads {

    private TestPayloads() {}

    public static Payload<TracesData> traces(int spanCount) {
        var spans = new Span[spanCount];
        for (var i = 0; i < spanCount; i++) {
            spans[i] = Fixtures.span("span-" + i, Span.Kind.INTERNAL);
        }
        return Payload.of(SignalDescriptor.TRACES, Fixtures.traceData(spans));
    }

    /// The context of a request that arrived with one header.
    public static ConsumeContext withHeader(String name, String... values) {
        return ConsumeContext.of(new ClientMetadata(Map.of(name, List.of(values))), Deadline.never());
    }
}
