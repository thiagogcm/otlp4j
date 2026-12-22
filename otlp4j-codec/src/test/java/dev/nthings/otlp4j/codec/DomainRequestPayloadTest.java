package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Domain payloads preserve telemetry when exported or replaced.
@DisplayName("Domain-backed payload")
class DomainRequestPayloadTest {

    private static DomainRequestPayload<
            TracesData,
            ExportTraceServiceRequest,
            ExportTraceServiceResponse> tracePayload(TracesData batch) {
        return new DomainRequestPayload<>(SignalCodec.TRACES, batch);
    }

    @Test
    @DisplayName("typed domain operations answer without encoding")
    void answersFromDomain() {
        var batch = Fixtures.traceData(
                Fixtures.span("a", Span.Kind.SERVER), Fixtures.span("b", Span.Kind.CLIENT));
        var payload = tracePayload(batch);

        assertThat(payload.signal()).isEqualTo(SignalDescriptor.TRACES);
        assertThat(payload.data()).isEqualTo(batch);
        assertThat(payload.itemCount()).isEqualTo(2L);
        assertThat(payload.routingMetadata().resources())
                .extracting(resource -> resource.getString("service.name"))
                .containsExactly("checkout");
    }

    @Test
    @DisplayName("the encoded request and its size come from the codec")
    void sizeAndBytes() {
        var batch = Fixtures.traceData(Fixtures.span("a", Span.Kind.SERVER));
        Payload<TracesData> payload = tracePayload(batch);
        var request = SignalCodec.TRACES.toProto(batch);

        assertThat(PayloadWire.size(payload)).isEqualTo(request.getSerializedSize());
        assertThat(PayloadWire.bytes(payload)).isEqualTo(request.toByteString());
    }

    @Test
    @DisplayName("replacement exports new telemetry and leaves the original payload intact")
    void replacementExportsNewData() throws InvalidProtocolBufferException {
        var batch = Fixtures.traceData(Fixtures.span("a", Span.Kind.SERVER));
        var payload = tracePayload(batch);
        var replacement = Fixtures.traceData(Fixtures.span("b", Span.Kind.CLIENT));
        var replaced = payload.withData(replacement);
        assertThat(sentSpanName(replaced)).isEqualTo("b");
        assertThat(sentSpanName(payload)).isEqualTo("a");
    }

    private static String sentSpanName(Payload<TracesData> payload) throws InvalidProtocolBufferException {
        return SignalCodec.TRACES.parseRequest(PayloadWire.bytes(payload).toByteArray())
                .getResourceSpans(0).getScopeSpans(0).getSpans(0).getName();
    }
}
