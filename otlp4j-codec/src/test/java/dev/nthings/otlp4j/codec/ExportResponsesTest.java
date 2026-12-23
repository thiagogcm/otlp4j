package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsPartialSuccess;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceResponse;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsPartialSuccess;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesPartialSuccess;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceResponse;
import io.opentelemetry.proto.collector.trace.v1.ExportTracePartialSuccess;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

@DisplayName("Export responses")
class ExportResponsesTest {

    private static final Provenance PROV =
            new Provenance(new ComponentId("otlp", "e"), ComponentKind.EXPORTER, SignalDescriptor.TRACES);

    /// For each signal, its own response for a partial success that rejected three items.
    static Stream<Arguments> partialSuccesses() {
        return Stream.of(
                Arguments.of(SignalDescriptor.TRACES, ExportTraceServiceResponse.newBuilder()
                        .setPartialSuccess(ExportTracePartialSuccess.newBuilder()
                                .setRejectedSpans(3).setErrorMessage("dropped"))
                        .build()),
                Arguments.of(SignalDescriptor.METRICS, ExportMetricsServiceResponse.newBuilder()
                        .setPartialSuccess(ExportMetricsPartialSuccess.newBuilder()
                                .setRejectedDataPoints(3).setErrorMessage("dropped"))
                        .build()),
                Arguments.of(SignalDescriptor.LOGS, ExportLogsServiceResponse.newBuilder()
                        .setPartialSuccess(ExportLogsPartialSuccess.newBuilder()
                                .setRejectedLogRecords(3).setErrorMessage("dropped"))
                        .build()),
                Arguments.of(SignalDescriptor.PROFILES, ExportProfilesServiceResponse.newBuilder()
                        .setPartialSuccess(ExportProfilesPartialSuccess.newBuilder()
                                .setRejectedProfiles(3).setErrorMessage("dropped"))
                        .build()));
    }

    @DisplayName("a partial success is written and read as the response of its own signal")
    @ParameterizedTest(name = "{0}")
    @MethodSource("partialSuccesses")
    void partialSuccess(SignalDescriptor<?> signal, Message response) throws InvalidProtocolBufferException {
        var partial = DeliveryResult.partial(3, "dropped", PROV);

        assertThat(ExportResponses.encode(signal, partial, WireEncoding.PROTOBUF)).isEqualTo(response.toByteArray());
        assertThat(ExportResponses.decode(response.toByteArray(), PROV)).isEqualTo(partial);
    }

    @DisplayName("an accepted payload is answered without a partial success")
    @Test
    void accepted() throws InvalidProtocolBufferException {
        var response = ExportResponses.encode(
                SignalDescriptor.TRACES, DeliveryResult.accepted(PROV), WireEncoding.PROTOBUF);

        assertThat(ExportTraceServiceResponse.parseFrom(response).hasPartialSuccess()).isFalse();
        assertThat(ExportResponses.decode(response, PROV)).isEqualTo(DeliveryResult.accepted(PROV));
    }

    @DisplayName("an empty partial success is none, and one with only a message is a warning")
    @Test
    void partialSuccessWithoutRejectedItems() throws InvalidProtocolBufferException {
        var empty = ExportTraceServiceResponse.newBuilder()
                .setPartialSuccess(ExportTracePartialSuccess.getDefaultInstance())
                .build();
        var warning = ExportTraceServiceResponse.newBuilder()
                .setPartialSuccess(ExportTracePartialSuccess.newBuilder().setErrorMessage("clock skew"))
                .build();

        assertThat(ExportResponses.decode(empty.toByteArray(), PROV)).isEqualTo(DeliveryResult.accepted(PROV));
        assertThat(ExportResponses.decode(warning.toByteArray(), PROV))
                .isEqualTo(DeliveryResult.partial(0, "clock skew", PROV));
    }
}
