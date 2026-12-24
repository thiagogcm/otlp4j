package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.TlsTestMaterial;
import dev.nthings.otlp4j.testing.TransportFixtures;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@Timeout(60)
@DisplayName("transport TLS")
class TlsTransportTest {

    private static final Tls IN_MEMORY =
            Tls.certificate(TlsTestMaterial.serverCertPem(), TlsTestMaterial.serverKeyPem());

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @DisplayName("in-memory TLS material is defensively copied")
    @Test
    void inlineMaterialIsDefensivelyCopied() {
        var cert = new byte[] {1};
        var key = new byte[] {2};
        var trust = new byte[] {3};
        var tls = (Tls.Inline) Tls.certificate(cert, key, trust);

        cert[0] = 9;
        key[0] = 9;
        trust[0] = 9;
        assertThat(tls.cert()).containsExactly(1);
        assertThat(tls.key()).containsExactly(2);
        assertThat(tls.trust()).containsExactly(3);

        tls.cert()[0] = 8;
        tls.key()[0] = 8;
        tls.trust()[0] = 8;
        assertThat(tls.cert()).containsExactly(1);
        assertThat(tls.key()).containsExactly(2);
        assertThat(tls.trust()).containsExactly(3);

        assertThat(tls)
                .isEqualTo(Tls.certificate(new byte[] {1}, new byte[] {2}, new byte[] {3}))
                .hasSameHashCodeAs(Tls.certificate(new byte[] {1}, new byte[] {2}, new byte[] {3}));
    }

    @DisplayName("a client that trusts the server's certificate round-trips, with material in memory or in files")
    @ParameterizedTest
    @EnumSource
    void aTrustingClientRoundTrips(OtlpProtocol protocol, @TempDir Path directory) throws Exception {
        var received = new CopyOnWriteArrayList<TracesData>();
        var inFiles = Tls.certificate(
                write(directory, "server-cert.pem", TlsTestMaterial.serverCertPem()),
                write(directory, "server-key.pem", TlsTestMaterial.serverKeyPem()));
        var authority = write(directory, "ca.pem", TlsTestMaterial.caPem());
        var sent = TransportFixtures.richTraceData();

        assertThat(export(protocol, IN_MEMORY, Tls.trust(TlsTestMaterial.caPem()), sent, received))
                .isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(export(protocol, inFiles, Tls.trust(authority), sent, received))
                .isInstanceOf(DeliveryResult.Accepted.class);

        assertThat(received).containsExactly(sent, sent);
    }

    @DisplayName("an untrusted client fails the TLS handshake")
    @Test
    void untrustedClientFailsHandshake() throws InterruptedException {
        var result = export(OtlpProtocol.GRPC, IN_MEMORY, Tls.systemTrust(), TransportFixtures.richTraceData(),
                new ArrayList<>());

        assertThat(result).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
            // A failed handshake never reached an answering server, so it is retryable.
            assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
            assertThat(rejected.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
        });
    }

    private static DeliveryResult export(
            OtlpProtocol protocol, Tls server, Tls client, TracesData batch, List<TracesData> received)
            throws InterruptedException {
        var running = cleanup.server(Loopback.receiver(protocol).withTls(server)
                .open(SignalConsumers.of(TRACES, Consumers.collecting(received))));
        return cleanup.client(Loopback.exporter(protocol, running.port()).withTls(client).open()).export(batch);
    }

    private static Path write(Path dir, String name, byte[] bytes) throws Exception {
        var path = dir.resolve(name);
        Files.write(path, bytes);
        return path;
    }
}
