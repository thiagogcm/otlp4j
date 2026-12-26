package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Signal;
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

    /// For each signal, its own response for a partial success that rejected three items.
    static Stream<Arguments> partialSuccesses() {
        return Stream.of(
                Arguments.of(Signal.TRACES, ExportTraceServiceResponse.newBuilder()
                        .setPartialSuccess(ExportTracePartialSuccess.newBuilder()
                                .setRejectedSpans(3).setErrorMessage("dropped"))
                        .build()),
                Arguments.of(Signal.METRICS, ExportMetricsServiceResponse.newBuilder()
                        .setPartialSuccess(ExportMetricsPartialSuccess.newBuilder()
                                .setRejectedDataPoints(3).setErrorMessage("dropped"))
                        .build()),
                Arguments.of(Signal.LOGS, ExportLogsServiceResponse.newBuilder()
                        .setPartialSuccess(ExportLogsPartialSuccess.newBuilder()
                                .setRejectedLogRecords(3).setErrorMessage("dropped"))
                        .build()),
                Arguments.of(Signal.PROFILES, ExportProfilesServiceResponse.newBuilder()
                        .setPartialSuccess(ExportProfilesPartialSuccess.newBuilder()
                                .setRejectedProfiles(3).setErrorMessage("dropped"))
                        .build()));
    }

    @DisplayName("a partial success is written and read as the response of its own signal")
    @ParameterizedTest(name = "{0}")
    @MethodSource("partialSuccesses")
    void partialSuccess(Signal<?> signal, Message response) throws InvalidMessageException {
        var partial = DeliveryResult.partial(3, "dropped");

        assertThat(ExportResponses.encode(signal, partial, WireEncoding.PROTOBUF)).isEqualTo(response.toByteArray());
        assertThat(ExportResponses.decode(response.toByteArray())).isEqualTo(partial);
    }

    @DisplayName("an accepted payload is answered without a partial success")
    @Test
    void accepted() throws InvalidProtocolBufferException, InvalidMessageException {
        var response = ExportResponses.encode(
                Signal.TRACES, DeliveryResult.accepted(), WireEncoding.PROTOBUF);

        assertThat(ExportTraceServiceResponse.parseFrom(response).hasPartialSuccess()).isFalse();
        assertThat(ExportResponses.decode(response)).isEqualTo(DeliveryResult.accepted());
    }

    @DisplayName("an empty partial success is none, and one with only a message is a warning")
    @Test
    void partialSuccessWithoutRejectedItems() throws InvalidMessageException {
        var empty = ExportTraceServiceResponse.newBuilder()
                .setPartialSuccess(ExportTracePartialSuccess.getDefaultInstance())
                .build();
        var warning = ExportTraceServiceResponse.newBuilder()
                .setPartialSuccess(ExportTracePartialSuccess.newBuilder().setErrorMessage("clock skew"))
                .build();

        assertThat(ExportResponses.decode(empty.toByteArray())).isEqualTo(DeliveryResult.accepted());
        assertThat(ExportResponses.decode(warning.toByteArray()))
                .isEqualTo(DeliveryResult.partial(0, "clock skew"));
    }

    @DisplayName("a partial success in several parts is read as one")
    @Test
    void partialSuccessInParts() throws InvalidMessageException {
        var rejected = ExportTraceServiceResponse.newBuilder()
                .setPartialSuccess(ExportTracePartialSuccess.newBuilder().setRejectedSpans(3))
                .build();
        var message = ExportTraceServiceResponse.newBuilder()
                .setPartialSuccess(ExportTracePartialSuccess.newBuilder().setErrorMessage("dropped"))
                .build();

        assertThat(ExportResponses.decode(WireMessages.join(rejected.toByteArray(), message.toByteArray())))
                .isEqualTo(DeliveryResult.partial(3, "dropped"));
    }

    @DisplayName("a response that is cut off or rejects fewer than no items is refused")
    @Test
    void invalidResponses() {
        var negative = ExportTraceServiceResponse.newBuilder()
                .setPartialSuccess(ExportTracePartialSuccess.newBuilder().setRejectedSpans(-1))
                .build();

        for (var response : new byte[][] {{0x0a, 0x7f, 0x01}, negative.toByteArray()}) {
            assertThatThrownBy(() -> ExportResponses.decode(response)).isInstanceOf(InvalidMessageException.class);
        }
    }
}
