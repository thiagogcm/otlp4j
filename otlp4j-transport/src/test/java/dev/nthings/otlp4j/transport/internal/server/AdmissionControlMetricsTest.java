package dev.nthings.otlp4j.transport.internal.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("AdmissionControl self-observability")
class AdmissionControlMetricsTest {

    private static final ComponentId RECEIVER = ComponentId.parse("otlp/in");

    private static final String REJECTED = "otlp4j.receiver.admission.rejected";
    private static final String IN_FLIGHT_REQ = "otlp4j.receiver.admission.in_flight.requests";
    private static final String IN_FLIGHT_BYTES = "otlp4j.receiver.admission.in_flight.bytes";

    @DisplayName("a capped control feeds the rejected counter and in-flight gauges")
    @Test
    void cappedControlReportsRejectionsAndInFlight() throws Exception {
        var registry = new RecordingGatewayMetrics();
        var admission = new AdmissionControl(
                ReceiverSettings.defaults(OtlpProtocol.GRPC).with(draft -> draft.maxInFlightRequests = 1), registry, RECEIVER);

        var permit = admission.admit();
        permit.reserve(40);
        assertThat(registry.gaugeValue(IN_FLIGHT_REQ)).isEqualTo(1);
        assertThat(registry.gaugeValue(IN_FLIGHT_BYTES)).isEqualTo(40);

        assertThatExceptionOfType(AtCapacityException.class).isThrownBy(admission::admit);
        assertThat(registry.counterValue(REJECTED, GatewayMetrics.attributes(RECEIVER))).isEqualTo(1);

        permit.close();
        assertThat(registry.gaugeValue(IN_FLIGHT_REQ)).isZero();
        admission.close();
    }

    @DisplayName("an uncapped control with a real registry still registers gauges and a zero rejected counter")
    @Test
    void uncappedWithRegistryStillObserves() throws Exception {
        var registry = new RecordingGatewayMetrics();
        var admission = new AdmissionControl(ReceiverSettings.defaults(OtlpProtocol.GRPC), registry, RECEIVER);

        var permit = admission.admit();
        permit.reserve(123);
        assertThat(registry.gaugeValue(IN_FLIGHT_REQ)).isEqualTo(1);
        assertThat(registry.gaugeValue(IN_FLIGHT_BYTES)).isEqualTo(123);
        assertThat(registry.counterValue(REJECTED)).isZero();

        permit.close();
        admission.close();
    }

    @DisplayName("close unregisters the in-flight gauges and is idempotent")
    @Test
    void closeUnregistersGaugesIdempotently() throws Exception {
        var registry = new RecordingGatewayMetrics();
        var admission = new AdmissionControl(
                ReceiverSettings.defaults(OtlpProtocol.GRPC).with(draft -> draft.maxInFlightBytes = 1000), registry, RECEIVER);

        var permit = admission.admit();
        permit.reserve(50);
        assertThat(registry.gaugeValue(IN_FLIGHT_BYTES)).isEqualTo(50);

        admission.close();
        assertThat(registry.gaugeValue(IN_FLIGHT_REQ)).isZero();
        assertThat(registry.gaugeValue(IN_FLIGHT_BYTES)).isZero();
        assertThatCode(admission::close).doesNotThrowAnyException();
        permit.close();
    }
}
