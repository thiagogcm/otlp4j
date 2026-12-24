package dev.nthings.otlp4j.transport.internal.server;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("AdmissionControl")
class AdmissionControlTest {

    private static AdmissionControl admission(ReceiverSettings settings) {
        return new AdmissionControl(settings, GatewayMetrics.noop(), ComponentId.parse("otlp"));
    }

    @DisplayName("request cap admits up to the limit, rejects beyond, and recovers on release")
    @Test
    void requestCapAdmitsAndRecovers() {
        var admission = admission(
                ReceiverSettings.defaults(OtlpProtocol.GRPC).with(draft -> draft.maxInFlightRequests = 2));

        var first = admission.tryAcquire(10);
        var second = admission.tryAcquire(10);
        assertThat(first).isNotNull();
        assertThat(second).isNotNull();
        assertThat(admission.inFlightRequests()).isEqualTo(2);

        assertThat(admission.tryAcquire(10)).isNull();

        first.close();
        assertThat(admission.inFlightRequests()).isEqualTo(1);
        var third = admission.tryAcquire(10);
        assertThat(third).isNotNull();
        second.close();
        third.close();
        assertThat(admission.inFlightRequests()).isZero();
        assertThat(admission.inFlightBytes()).isZero();
    }

    @DisplayName("byte cap rejects a request that would exceed it while others are in flight")
    @Test
    void byteCapRejectsOvershoot() {
        var admission = admission(
                ReceiverSettings.defaults(OtlpProtocol.GRPC).with(draft -> draft.maxInFlightBytes = 100));

        var first = admission.tryAcquire(60);
        assertThat(first).isNotNull();
        assertThat(admission.inFlightBytes()).isEqualTo(60);

        assertThat(admission.tryAcquire(50)).isNull();
        assertThat(admission.inFlightBytes()).isEqualTo(60);

        var second = admission.tryAcquire(40);
        assertThat(second).isNotNull();
        first.close();
        second.close();
        assertThat(admission.inFlightBytes()).isZero();
    }

    @DisplayName("progress guarantee: an oversized request is admitted when nothing is in flight")
    @Test
    void oversizedRequestAdmittedWhenIdle() {
        var admission = admission(
                ReceiverSettings.defaults(OtlpProtocol.GRPC).with(draft -> draft.maxInFlightBytes = 100));

        var oversized = admission.tryAcquire(10_000);
        assertThat(oversized).isNotNull();
        assertThat(admission.inFlightBytes()).isEqualTo(10_000);

        assertThat(admission.tryAcquire(1)).isNull();

        oversized.close();
        assertThat(admission.inFlightBytes()).isZero();
        var next = admission.tryAcquire(1);
        assertThat(next).isNotNull();
        next.close();
    }

    @DisplayName("permit close is idempotent")
    @Test
    void permitCloseIsIdempotent() {
        var admission = admission(
                ReceiverSettings.defaults(OtlpProtocol.GRPC).with(draft -> {
                    draft.maxInFlightRequests = 1;
                    draft.maxInFlightBytes = 100;
                }));

        var permit = admission.tryAcquire(40);
        assertThat(permit).isNotNull();
        permit.close();
        permit.close();
        permit.close();
        assertThat(admission.inFlightRequests()).isZero();
        assertThat(admission.inFlightBytes()).isZero();
    }

    @DisplayName("disabled limits admit concurrent requests")
    @Test
    void disabledLimitsAreUnlimited() {
        var admission = admission(ReceiverSettings.defaults(OtlpProtocol.GRPC));
        var first = admission.tryAcquire(60);
        var second = admission.tryAcquire(60);
        var third = admission.tryAcquire(60);
        assertThat(first).isNotNull();
        assertThat(second).isNotNull();
        assertThat(third).isNotNull();
        first.close();
        second.close();
        third.close();
    }
}
