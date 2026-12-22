package dev.nthings.otlp4j.transport;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import java.time.Duration;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Configs keep explicit settings through copies and derive the ones left unset.
@DisplayName("OTLP component configs")
class OtlpComponentConfigTest {

    @DisplayName("queue, noQueue and redelivery survive toBuilder")
    @Test
    void queueKnobsRoundTrip() {
        var queue = new DeliveryQueuePolicy(1024, 2, OverflowPolicy.DROP_OLDEST, null, null);
        var redelivery = new RedeliveryPolicy(
                new BackoffPolicy(Duration.ofMillis(10), 2.0, 0.0, Duration.ofMillis(40)), Duration.ofSeconds(1));
        var tuned = OtlpExporterConfig.builder().queue(queue).redelivery(redelivery).build();
        assertThat(tuned.toBuilder().build()).isEqualTo(tuned);

        var unqueued = tuned.toBuilder().noQueue().build();
        assertThat(unqueued.queue()).isNull();
        assertThat(unqueued.redelivery()).isEqualTo(redelivery);
        assertThat(unqueued.toBuilder().build().queue()).isNull();
        assertThat(unqueued.toBuilder().queue(queue).build().queue()).isEqualTo(queue);
    }

    @DisplayName("an unset total timeout falls back to the per-attempt bound")
    @Test
    void totalTimeoutFallsBackToPerAttempt() {
        var config = OtlpExporterConfig.builder().timeout(Duration.ofSeconds(7)).build();
        assertThat(config.timeout().perAttempt()).isEqualTo(Duration.ofSeconds(7));
        assertThat(config.timeout().total()).isEqualTo(Duration.ofSeconds(7));
    }

    @DisplayName("the ephemeral-port copy binds port 0 and keeps every other field")
    @Test
    void receiverEphemeralCopy() {
        var config = new OtlpReceiverConfig(
                Set.of(OtlpProtocol.GRPC), "0.0.0.0", 4317, Tls.disabled(), ClientAuth.NONE, 1024, Duration.ofSeconds(7), 8, 2048L,
                Duration.ofSeconds(1));
        var ephemeral = config.withEphemeralPort();
        assertThat(ephemeral.port()).isZero();
        assertThat(ephemeral.bindHost()).isEqualTo("0.0.0.0");
        assertThat(ephemeral.maxClientTimeout()).isEqualTo(Duration.ofSeconds(7));
        assertThat(ephemeral.maxInFlightRequests()).isEqualTo(8);
    }
}
