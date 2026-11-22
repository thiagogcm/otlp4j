package dev.nthings.otlp4j.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.policy.TimeoutPolicy;
import java.time.Duration;
import java.util.Set;
import java.util.HashMap;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Validate configuration inputs and preserve explicit builder settings.
@DisplayName("OTLP component configs")
class OtlpComponentConfigTest {

    @DisplayName("the exporter builder carries every knob onto the record")
    @Test
    void exporterBuilderCarriesKnobs() {
        var retry = new RetryPolicy(2, BackoffPolicy.defaults(), false);
        var config = OtlpExporterConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF).build()
                .toBuilder()
                .endpoint("collector", 4319)
                .path("/otlp")
                .tls(Tls.systemTrust())
                .addHeader("authorization", "Bearer t")
                .compression(Compression.GZIP)
                .retryPolicy(retry)
                .timeoutPolicy(new TimeoutPolicy(Duration.ofSeconds(3), Duration.ofSeconds(15)))
                .build();

        assertThat(config.host()).isEqualTo("collector");
        assertThat(config.port()).isEqualTo(4319);
        assertThat(config.path()).isEqualTo("/otlp");
        assertThat(config.tls()).isEqualTo(Tls.systemTrust());
        assertThat(config.compression()).isEqualTo(Compression.GZIP);
        assertThat(config.headers()).containsEntry("authorization", "Bearer t");
        assertThat(config.retry()).isEqualTo(retry);
        assertThat(config.timeout().perAttempt()).isEqualTo(Duration.ofSeconds(3));
        assertThat(config.timeout().total()).isEqualTo(Duration.ofSeconds(15));
    }

    @DisplayName("queue and redelivery default to the Collector defaults in both defaults() and the builder")
    @Test
    void queueAndRedeliveryDefaults() {
        var fromDefaults = OtlpExporterConfig.defaults();
        var fromBuilder = OtlpExporterConfig.builder().build();

        for (var config : new OtlpExporterConfig[] {fromDefaults, fromBuilder}) {
            assertThat(config.queue()).isEqualTo(DeliveryQueuePolicy.defaults());
            assertThat(config.redelivery()).isEqualTo(RedeliveryPolicy.defaults());
        }
    }

    @DisplayName("queue, noQueue and redelivery set the record and survive toBuilder")
    @Test
    void queueKnobsRoundTrip() {
        var queue = new DeliveryQueuePolicy(10, 2, OverflowPolicy.DROP_OLDEST);
        var redelivery = new RedeliveryPolicy(
                new BackoffPolicy(Duration.ofMillis(10), 2.0, 0.0, Duration.ofMillis(40)), Duration.ofSeconds(1));
        var tuned = OtlpExporterConfig.builder().queue(queue).redelivery(redelivery).build();
        assertThat(tuned.queue()).isEqualTo(queue);
        assertThat(tuned.redelivery()).isEqualTo(redelivery);
        assertThat(tuned.toBuilder().build()).isEqualTo(tuned);

        var unqueued = tuned.toBuilder().noQueue().build();
        assertThat(unqueued.queue()).isNull();
        assertThat(unqueued.redelivery()).isEqualTo(redelivery);
        assertThat(unqueued.toBuilder().build().queue()).isNull();
        assertThat(unqueued.toBuilder().queue(queue).build().queue()).isEqualTo(queue);

        assertThatThrownBy(() -> OtlpExporterConfig.builder().queue(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> OtlpExporterConfig.builder().redelivery(null))
                .isInstanceOf(NullPointerException.class);
    }

    @DisplayName("an unset total timeout falls back to the per-attempt bound")
    @Test
    void totalTimeoutFallsBackToPerAttempt() {
        var config = OtlpExporterConfig.builder().timeout(Duration.ofSeconds(7)).build();
        assertThat(config.timeout().perAttempt()).isEqualTo(Duration.ofSeconds(7));
        assertThat(config.timeout().total()).isEqualTo(Duration.ofSeconds(7));
    }

    @DisplayName("exporter config rejects an out-of-range port and defensively copies headers")
    @Test
    void exporterConfigValidates() {
        assertThatThrownBy(() -> OtlpExporterConfig.builder().port(70000).build())
                .isInstanceOf(IllegalArgumentException.class);
        var headers = new HashMap<String, String>();
        headers.put("a", "b");
        var config = OtlpExporterConfig.builder().headers(headers).build();
        headers.put("c", "d");
        assertThat(config.headers()).containsOnlyKeys("a");
        assertThatThrownBy(() -> OtlpExporterConfig.builder()
                        .maxRequestBytes((long) Integer.MAX_VALUE + 1)
                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxRequestBytes");
        assertThatThrownBy(() -> OtlpExporterConfig.builder()
                        .maxResponseBytes((long) Integer.MAX_VALUE + 1)
                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxResponseBytes");
    }

    @DisplayName("the receiver builder carries every knob onto the record")
    @Test
    void receiverBuilderCarriesKnobs() {
        var config = OtlpReceiverConfig.builder()
                .bindHost("0.0.0.0")
                .port(9999)
                .maxInboundMessageSizeBytes(1024)
                .maxClientTimeout(Duration.ofSeconds(7))
                .maxInFlightRequests(8)
                .maxInFlightBytes(2048L)
                .throttleRetryAfter(Duration.ofSeconds(1))
                .build();
        assertThat(config.bindHost()).isEqualTo("0.0.0.0");
        assertThat(config.port()).isEqualTo(9999);
        assertThat(config.maxInboundMessageSizeBytes()).isEqualTo(1024);
        assertThat(config.maxClientTimeout()).isEqualTo(Duration.ofSeconds(7));
        assertThat(config.maxInFlightRequests()).isEqualTo(8);
        assertThat(config.maxInFlightBytes()).isEqualTo(2048L);
        assertThat(config.throttleRetryAfter()).isEqualTo(Duration.ofSeconds(1));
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

    @DisplayName("receiver config rejects an out-of-range port, a null bind host, and bad limits")
    @Test
    void receiverConfigValidates() {
        assertThatThrownBy(() -> OtlpReceiverConfig.builder().port(-1).build())
                .isInstanceOf(IllegalArgumentException.class);
        var timeout = OtlpReceiverConfig.DEFAULT_MAX_CLIENT_TIMEOUT;
        assertThatThrownBy(() -> new OtlpReceiverConfig(
                        Set.of(OtlpProtocol.GRPC), null, 0, Tls.disabled(), ClientAuth.NONE, 1, timeout, 0, 0, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new OtlpReceiverConfig(
                        Set.of(OtlpProtocol.GRPC), "localhost", 0, Tls.disabled(), ClientAuth.NONE, 0, timeout, 0, 0, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OtlpReceiverConfig(
                        Set.of(OtlpProtocol.GRPC), "localhost", 0, Tls.disabled(), ClientAuth.NONE, 1, null, 0, 0, null))
                .isInstanceOf(NullPointerException.class);
        for (var bad : new Duration[] {Duration.ZERO, Duration.ofSeconds(-1)}) {
            assertThatThrownBy(() -> OtlpReceiverConfig.builder().maxClientTimeout(bad).build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("maxClientTimeout");
        }
    }
}
