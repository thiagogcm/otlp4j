package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.testing.TransportFixtures;
import dev.nthings.otlp4j.testing.conformance.TlsTestMaterial;
import dev.nthings.otlp4j.transport.Tls;
import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/// Enforced mutual TLS through the transport-specific [ClientAuth] builder knob. Under
/// [ClientAuth#REQUIRE] a certless client is rejected at
/// the TLS handshake and a client presenting the test certificate succeeds; under [ClientAuth#OPTIONAL]
/// a certless client still succeeds. The neutral config records are untouched: the mode is an
/// Armeria-builder knob only.
@Timeout(60)
@DisplayName("Armeria enforced mutual TLS")
class ArmeriaMutualTlsTest {

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @DisplayName("gRPC REQUIRE: a client presenting its certificate is accepted")
    @Test
    void grpcRequireAcceptsClientCert() {
        var receiver = requireReceiver(OtlpProtocol.GRPC);
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .endpoint("localhost", receiver.port())
                        .tls(Tls.custom(TlsTestMaterial.clientCertPem(), TlsTestMaterial.clientKeyPem(),
                        TlsTestMaterial.caPem()))
                        .timeout(Duration.ofSeconds(5))
                        .retryPolicy(new RetryPolicy(1, BackoffPolicy.defaults(), false))
                        .build())
                .build()
                .start();
        cleanup.client(exporter);

        assertThat(exporter.export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
    }

    @DisplayName("gRPC REQUIRE: a certless client is rejected at the handshake")
    @Test
    void grpcRequireRejectsCertlessClient() {
        var receiver = requireReceiver(OtlpProtocol.GRPC);
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .endpoint("localhost", receiver.port())
                        .tls(Tls.trust(TlsTestMaterial.caPem()))
                        .timeout(Duration.ofSeconds(5))
                        .retryPolicy(new RetryPolicy(1, BackoffPolicy.defaults(), false))
                        .build())
                .build()
                .start();
        cleanup.client(exporter);

        assertThat(exporter.export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                    // A failed handshake never reached an answering server, so it is retryable.
                    assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
                    assertThat(rejected.downstream()).isTrue();
                });
    }

    @DisplayName("HTTP REQUIRE: a client presenting its certificate is accepted")
    @Test
    void httpRequireAcceptsClientCert() {
        var receiver = requireReceiver(OtlpProtocol.HTTP_PROTOBUF);
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .protocol(OtlpProtocol.HTTP_PROTOBUF)
                        .endpoint("localhost", receiver.port())
                        .tls(Tls.custom(TlsTestMaterial.clientCertPem(), TlsTestMaterial.clientKeyPem(),
                        TlsTestMaterial.caPem()))
                        .timeout(Duration.ofSeconds(5))
                        .retryPolicy(new RetryPolicy(1, BackoffPolicy.defaults(), false))
                        .build())
                .build()
                .start();
        cleanup.client(exporter);

        assertThat(exporter.export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
    }

    @DisplayName("HTTP REQUIRE: a certless client is rejected at the handshake")
    @Test
    void httpRequireRejectsCertlessClient() {
        var receiver = requireReceiver(OtlpProtocol.HTTP_PROTOBUF);
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .protocol(OtlpProtocol.HTTP_PROTOBUF)
                        .endpoint("localhost", receiver.port())
                        .tls(Tls.trust(TlsTestMaterial.caPem()))
                        .timeout(Duration.ofSeconds(5))
                        .retryPolicy(new RetryPolicy(1, BackoffPolicy.defaults(), false))
                        .build())
                .build()
                .start();
        cleanup.client(exporter);

        assertThat(exporter.export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                    // A failed handshake never reached an answering server, so it is retryable.
                    assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
                    assertThat(rejected.downstream()).isTrue();
                });
    }

    @DisplayName("OPTIONAL: a certless client still succeeds")
    @Test
    void optionalAcceptsCertlessClient() {
        var receiver = OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder()
                        .tls(Tls.custom(TlsTestMaterial.serverCertPem(), TlsTestMaterial.serverKeyPem(),
                        TlsTestMaterial.caPem()))
                        .clientAuth(ClientAuth.OPTIONAL)
                        .ephemeralPort()
                        .build())
                .route(TRACES, Consumers.accepting())
                .build()
                .start();
        cleanup.receiver(receiver);

        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .endpoint("localhost", receiver.port())
                        .tls(Tls.trust(TlsTestMaterial.caPem()))
                        .timeout(Duration.ofSeconds(5))
                        .retryPolicy(new RetryPolicy(1, BackoffPolicy.defaults(), false))
                        .build())
                .build()
                .start();
        cleanup.client(exporter);

        assertThat(exporter.export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
    }

    @DisplayName("REQUIRE without a trust anchor fails fast at start")
    @Test
    void requireWithoutTrustAnchorFails() {
        var receiver = OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder()
                        .tls(Tls.custom(TlsTestMaterial.serverCertPem(), TlsTestMaterial.serverKeyPem(), null))
                        .clientAuth(ClientAuth.REQUIRE)
                        .ephemeralPort()
                        .build())
                .route(TRACES, Consumers.accepting())
                .build();
        assertThatThrownBy(receiver::start)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trust anchor");
    }

    private OtlpReceiver requireReceiver(OtlpProtocol protocol) {
        var config = OtlpReceiverConfig.builder()
                .protocols(protocol)
                .tls(Tls.custom(TlsTestMaterial.serverCertPem(), TlsTestMaterial.serverKeyPem(),
                        TlsTestMaterial.caPem()))
                .clientAuth(ClientAuth.REQUIRE)
                .ephemeralPort()
                .build();
        var receiver = OtlpReceiver.builder()
                .config(config)
                .route(TRACES, Consumers.accepting())
                .build()
                .start();
        cleanup.receiver(receiver);
        return receiver;
    }
}
