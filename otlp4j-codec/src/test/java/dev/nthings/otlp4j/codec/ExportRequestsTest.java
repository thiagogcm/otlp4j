package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Export requests")
class ExportRequestsTest {

    @Test
    @DisplayName("a transform forwards the received request, unknown fields included, unless it changes something")
    void aTransformKeepsTheReceivedRequestUnlessItChangesSomething() throws InvalidProtocolBufferException {
        var request = requestWithUnknownField();
        Payload<TracesData> payload = new ReceivedRequestPayload<>(TRACES.codec(), WireBytes.of(request.toByteArray()));

        var untouched = payload.withData(payload.data().mapSpans(span -> rename(span, "absent", "renamed")));
        assertThat(ExportRequests.bytes(untouched)).isEqualTo(WireBytes.of(request.toByteArray()));

        var unfiltered = payload.withData(Signal.TRACES.filterResources(payload.data(), _ -> true));
        assertThat(ExportRequests.bytes(unfiltered)).isEqualTo(WireBytes.of(request.toByteArray()));

        var renamed = payload.withData(payload.data().mapSpans(span -> rename(span, "checkout", "renamed")));
        var encoded = ExportTraceServiceRequest.parseFrom(ExportRequests.bytes(renamed).toByteArray());
        assertThat(encoded.getResourceSpans(0).getScopeSpans(0).getSpans(0).getName()).isEqualTo("renamed");
    }

    private static ExportTraceServiceRequest requestWithUnknownField() {
        var unknowns = UnknownFieldSet.newBuilder()
                .mergeField(999, UnknownFieldSet.Field.newBuilder().addVarint(42).build())
                .build();
        return TRACES.toProto(Fixtures.traceData(Fixtures.span("checkout", Span.Kind.SERVER))).toBuilder()
                .setUnknownFields(unknowns)
                .build();
    }

    private static Span rename(Span span, String from, String to) {
        return span.name().equals(from) ? span.toBuilder().name(to).build() : span;
    }
}
