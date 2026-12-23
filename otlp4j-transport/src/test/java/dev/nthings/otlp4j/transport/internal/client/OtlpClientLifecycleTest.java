package dev.nthings.otlp4j.transport.internal.client;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.testing.conformance.TlsTestMaterial;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.Tls;
import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/// Client shutdown and incomplete mutual-TLS material.
@Timeout(60)
@DisplayName("OtlpClient lifecycle")
class OtlpClientLifecycleTest {

    private static OtlpExporterConfig config(Tls tls) {
        return OtlpExporterConfig.builder().endpoint("localhost", 4317).tls(tls).build();
    }

    private static void startAndShutdown(OtlpClient client) throws Exception {
        client.start();
        client.shutdown(TimeBudget.of(Duration.ofSeconds(5)));
    }

    @DisplayName("a plaintext gRPC client builds and drains")
    @Test
    void plaintextGrpcDrains() {
        var client = new OtlpClient(config(Tls.disabled()), ExporterMetrics.noop());
        assertThatCode(() -> startAndShutdown(client)).doesNotThrowAnyException();
        assertThatThrownBy(client::start).isInstanceOf(IllegalStateException.class);
        assertThatCode(() -> client.shutdown(TimeBudget.of(Duration.ZERO)))
                .doesNotThrowAnyException();
    }

    @DisplayName("incomplete client mutual-TLS material is rejected at startup")
    @Test
    void incompleteMutualRejected() {
        var tls = Tls.custom(TlsTestMaterial.clientCertPem(), (byte[]) null, TlsTestMaterial.caPem());
        assertThatThrownBy(() -> {
            var client = new OtlpClient(config(tls), ExporterMetrics.noop());
            client.start();
        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("certificate and key");
    }
}
