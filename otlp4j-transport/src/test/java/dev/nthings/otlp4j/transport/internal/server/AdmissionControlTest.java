package dev.nthings.otlp4j.transport.internal.server;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("AdmissionControl")
class AdmissionControlTest {

    private static AdmissionControl admission(OtlpReceiverConfig config) {
        return AdmissionControl.of(config, GatewayMetrics.noop(), ComponentId.parse("otlp"));
    }

    @DisplayName("request cap admits up to the limit, rejects beyond, and recovers on release")
    @Test
    void requestCapAdmitsAndRecovers() {
        var admission = admission(
                OtlpReceiverConfig.builder().maxInFlightRequests(2).build());

        var first = admission.tryAcquire(() -> 10);
        var second = admission.tryAcquire(() -> 10);
        assertThat(first).isNotNull();
        assertThat(second).isNotNull();
        assertThat(admission.inFlightRequests()).isEqualTo(2);

        assertThat(admission.tryAcquire(() -> 10)).isNull();
        assertThat(admission.rejectedCount()).isEqualTo(1);

        first.close();
        assertThat(admission.inFlightRequests()).isEqualTo(1);
        var third = admission.tryAcquire(() -> 10);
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
                OtlpReceiverConfig.builder().maxInFlightBytes(100).build());

        var first = admission.tryAcquire(() -> 60);
        assertThat(first).isNotNull();
        assertThat(admission.inFlightBytes()).isEqualTo(60);

        assertThat(admission.tryAcquire(() -> 50)).isNull();
        assertThat(admission.inFlightBytes()).isEqualTo(60);
        assertThat(admission.rejectedCount()).isEqualTo(1);

        var second = admission.tryAcquire(() -> 40);
        assertThat(second).isNotNull();
        first.close();
        second.close();
        assertThat(admission.inFlightBytes()).isZero();
    }

    @DisplayName("progress guarantee: an oversized request is admitted when nothing is in flight")
    @Test
    void oversizedRequestAdmittedWhenIdle() {
        var admission = admission(
                OtlpReceiverConfig.builder().maxInFlightBytes(100).build());

        var oversized = admission.tryAcquire(() -> 10_000);
        assertThat(oversized).isNotNull();
        assertThat(admission.inFlightBytes()).isEqualTo(10_000);

        // While the oversized request is in flight, further requests are rejected.
        assertThat(admission.tryAcquire(() -> 1)).isNull();

        oversized.close();
        assertThat(admission.inFlightBytes()).isZero();
        var next = admission.tryAcquire(() -> 1);
        assertThat(next).isNotNull();
        next.close();
    }

    @DisplayName("permit close is idempotent")
    @Test
    void permitCloseIsIdempotent() {
        var admission = admission(
                OtlpReceiverConfig.builder().maxInFlightRequests(1).maxInFlightBytes(100).build());

        var permit = admission.tryAcquire(() -> 40);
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
        var admission = admission(OtlpReceiverConfig.builder().build());
        var first = admission.tryAcquire(() -> 60);
        var second = admission.tryAcquire(() -> 60);
        var third = admission.tryAcquire(() -> 60);
        assertThat(first).isNotNull();
        assertThat(second).isNotNull();
        assertThat(third).isNotNull();
        first.close();
        second.close();
        third.close();

    }
}
