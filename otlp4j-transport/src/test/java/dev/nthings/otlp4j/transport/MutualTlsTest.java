package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.testing.TlsTestMaterial;
import dev.nthings.otlp4j.testing.TransportFixtures;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@Timeout(60)
@DisplayName("enforced mutual TLS")
class MutualTlsTest {

    private static final Tls SERVER = Tls.certificate(
            TlsTestMaterial.serverCertPem(), TlsTestMaterial.serverKeyPem(), TlsTestMaterial.caPem());
    private static final Tls CLIENT = Tls.certificate(
            TlsTestMaterial.clientCertPem(), TlsTestMaterial.clientKeyPem(), TlsTestMaterial.caPem());
    private static final Tls CLIENT_WITHOUT_CERTIFICATE = Tls.trust(TlsTestMaterial.caPem());

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    private static DeliveryResult export(OtlpProtocol protocol, ClientAuth clientAuth, Tls client)
            throws InterruptedException {
        var server = cleanup.server(Loopback.receiver(protocol).withTls(SERVER).withClientAuth(clientAuth)
                .open(SignalConsumers.of(TRACES, Consumers.accepting())));
        return cleanup.client(Loopback.exporter(protocol, server.port()).withTls(client).open())
                .export(TransportFixtures.richTraceData());
    }

    @DisplayName("REQUIRE: a client presenting its certificate is accepted")
    @ParameterizedTest
    @EnumSource
    void requireAcceptsAClientWithACertificate(OtlpProtocol protocol) throws InterruptedException {
        assertThat(export(protocol, ClientAuth.REQUIRE, CLIENT)).isInstanceOf(DeliveryResult.Accepted.class);
    }

    @DisplayName("REQUIRE: a client without one is rejected at the handshake")
    @ParameterizedTest
    @EnumSource
    void requireRejectsAClientWithoutACertificate(OtlpProtocol protocol) throws InterruptedException {
        assertThat(export(protocol, ClientAuth.REQUIRE, CLIENT_WITHOUT_CERTIFICATE))
                .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                    // A failed handshake never reached an answering server, so it is retryable.
                    assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
                    assertThat(rejected.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
                });
    }

    @DisplayName("OPTIONAL: a client without a certificate still succeeds")
    @Test
    void optionalAcceptsAClientWithoutACertificate() throws InterruptedException {
        assertThat(export(OtlpProtocol.GRPC, ClientAuth.OPTIONAL, CLIENT_WITHOUT_CERTIFICATE))
                .isInstanceOf(DeliveryResult.Accepted.class);
    }

    @DisplayName("REQUIRE without a trust anchor does not open")
    @Test
    void requireWithoutTrustAnchorFails() {
        var receiver = Loopback.receiver(OtlpProtocol.GRPC)
                .withTls(Tls.certificate(TlsTestMaterial.serverCertPem(), TlsTestMaterial.serverKeyPem()))
                .withClientAuth(ClientAuth.REQUIRE);

        assertThatIllegalArgumentException().isThrownBy(() -> receiver.open(SignalConsumers.none()))
                .withMessageContaining("trust anchor");
    }
}
