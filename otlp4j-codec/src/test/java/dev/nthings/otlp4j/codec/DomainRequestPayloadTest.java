package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Domain-backed payload")
class DomainRequestPayloadTest {

    @Test
    @DisplayName("replacement exports new telemetry and leaves the original payload intact")
    void replacementExportsNewData() throws InvalidProtocolBufferException {
        var batch = Fixtures.traceData(Fixtures.span("a", Span.Kind.SERVER));
        var payload = new DomainRequestPayload<>(TRACES.codec(), batch);
        var replacement = Fixtures.traceData(Fixtures.span("b", Span.Kind.CLIENT));
        var replaced = payload.withData(replacement);
        assertThat(sentSpanName(replaced)).isEqualTo("b");
        assertThat(sentSpanName(payload)).isEqualTo("a");
    }

    private static String sentSpanName(Payload<TracesData> payload) throws InvalidProtocolBufferException {
        return ExportTraceServiceRequest.parseFrom(ExportRequests.bytes(payload).toByteArray())
                .getResourceSpans(0).getScopeSpans(0).getSpans(0).getName();
    }
}
