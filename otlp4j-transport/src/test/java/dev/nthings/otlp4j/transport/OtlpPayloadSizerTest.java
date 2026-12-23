package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("OTLP payload sizing")
class OtlpPayloadSizerTest {

    @DisplayName("the exact sizer weighs any payload at its request size")
    @Test
    void exactSizerWeighsAnyPayload() throws Exception {
        var batch = Fixtures.traceData(
                Fixtures.span("a", Span.Kind.SERVER), Fixtures.span("b", Span.Kind.CLIENT));
        var inProcess = Payload.of(TRACES, batch);
        var request = ExportRequests.bytes(inProcess).toByteArray();
        var received = ExportRequests.decode(TRACES, request, WireEncoding.PROTOBUF);
        // A received payload whose batch a transform replaced.
        var replaced = received.withData(Fixtures.traceData(Fixtures.span("c", Span.Kind.SERVER)));
        var replacedSize = ExportRequests.bytes(Payload.of(TRACES, replaced.data())).size();

        var exact = OtlpPayloadSizer.exact();
        assertThat(exact.sizeOf(inProcess)).isEqualTo(request.length);
        assertThat(exact.sizeOf(received)).isEqualTo(request.length);
        assertThat(exact.sizeOf(replaced)).isEqualTo(replacedSize);
    }
}
