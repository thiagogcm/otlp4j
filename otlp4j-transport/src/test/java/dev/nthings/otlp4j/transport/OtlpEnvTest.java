package dev.nthings.otlp4j.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("OTLP environment configuration")
class OtlpEnvTest {

    private static final Path CA = Path.of("/ca.pem");
    private static final Path CERTIFICATE = Path.of("/client.pem");
    private static final Path KEY = Path.of("/client.key");

    private static OtlpExporter exporter(Map<String, String> variables) {
        return OtlpExporter.fromEnvironment(variables::get);
    }

    @DisplayName("without variables, or with empty ones, the defaults stand")
    @Test
    void unsetVariables() {
        assertThat(exporter(Map.of())).isEqualTo(OtlpExporter.grpc());
        assertThat(exporter(Map.of(OtlpEnv.ENDPOINT, "", OtlpEnv.PROTOCOL, ""))).isEqualTo(OtlpExporter.grpc());
    }

    @DisplayName("the endpoint is read as the URL of an exporter is")
    @ParameterizedTest
    @ValueSource(strings = {"http://collector:4318", "https://collector", "https://[::1]/otlp"})
    void endpoint(String url) {
        assertThat(exporter(Map.of(OtlpEnv.ENDPOINT, url))).isEqualTo(OtlpExporter.grpc(url));
    }

    @DisplayName("the protocol decides the default port, and leaves that of an endpoint alone")
    @Test
    void protocol() {
        assertThat(exporter(Map.of(OtlpEnv.PROTOCOL, "grpc"))).isEqualTo(OtlpExporter.grpc());
        assertThat(exporter(Map.of(OtlpEnv.PROTOCOL, "HTTP/protobuf"))).isEqualTo(OtlpExporter.http());
        assertThat(exporter(Map.of(OtlpEnv.PROTOCOL, "http/protobuf", OtlpEnv.ENDPOINT, "http://collector:9000")))
                .isEqualTo(OtlpExporter.http("http://collector:9000"));
    }

    @DisplayName("certificates replace the system's trust for an https endpoint")
    @Test
    void certificatesOfAnHttpsEndpoint() {
        var exporter = OtlpExporter.grpc("https://collector:4317");

        assertThat(exporter(Map.of(OtlpEnv.ENDPOINT, "https://collector:4317", OtlpEnv.CERTIFICATE, "/ca.pem")))
                .isEqualTo(exporter.withTls(Tls.trust(CA)));
        assertThat(exporter(Map.of(OtlpEnv.ENDPOINT, "https://collector:4317", OtlpEnv.CERTIFICATE, "/ca.pem",
                OtlpEnv.CLIENT_CERTIFICATE, "/client.pem", OtlpEnv.CLIENT_KEY, "/client.key")))
                .isEqualTo(exporter.withTls(Tls.certificate(CERTIFICATE, KEY, CA)));
    }

    @DisplayName("the scheme of an endpoint wins over certificates and the insecure flag")
    @Test
    void theSchemeWins() {
        assertThat(exporter(Map.of(OtlpEnv.ENDPOINT, "http://collector:4317", OtlpEnv.CERTIFICATE, "/ca.pem")))
                .isEqualTo(OtlpExporter.grpc("http://collector:4317"));
        assertThat(exporter(Map.of(OtlpEnv.ENDPOINT, "https://collector:4317", OtlpEnv.INSECURE, "true")))
                .isEqualTo(OtlpExporter.grpc("https://collector:4317"));
    }

    @DisplayName("without an endpoint, a certificate turns TLS on unless the insecure flag forbids it")
    @Test
    void tlsWithoutAnEndpoint() {
        assertThat(exporter(Map.of(OtlpEnv.CERTIFICATE, "/ca.pem")))
                .isEqualTo(OtlpExporter.grpc().withTls(Tls.trust(CA)));
        assertThat(exporter(Map.of(OtlpEnv.CLIENT_CERTIFICATE, "/client.pem", OtlpEnv.CLIENT_KEY, "/client.key")))
                .isEqualTo(OtlpExporter.grpc().withTls(Tls.certificate(CERTIFICATE, KEY)));
        assertThat(exporter(Map.of(OtlpEnv.CERTIFICATE, "/ca.pem", OtlpEnv.INSECURE, "true")))
                .isEqualTo(OtlpExporter.grpc());
        assertThat(exporter(Map.of(OtlpEnv.INSECURE, "false"))).isEqualTo(OtlpExporter.grpc());
    }

    @DisplayName("header values are percent-decoded, leaving '+' literal, and code can replace them")
    @Test
    void headers() {
        var exporter = exporter(Map.of(OtlpEnv.HEADERS, " authorization=Bearer%20xyz , X-Tenant=a+b "));

        assertThat(exporter).isEqualTo(
                OtlpExporter.grpc().withHeaders(Map.of("authorization", "Bearer xyz", "x-tenant", "a+b")));
        assertThat(exporter.withHeader("x-tenant", "mine")).isEqualTo(
                OtlpExporter.grpc().withHeaders(Map.of("authorization", "Bearer xyz", "x-tenant", "mine")));
    }

    @DisplayName("the timeout is a number of milliseconds")
    @Test
    void timeout() {
        assertThat(exporter(Map.of(OtlpEnv.TIMEOUT, "5000")))
                .isEqualTo(OtlpExporter.grpc().withTimeout(Duration.ofSeconds(5)));
    }

    @DisplayName("compression is read in any case")
    @Test
    void compression() {
        assertThat(exporter(Map.of(OtlpEnv.COMPRESSION, "GZIP")))
                .isEqualTo(OtlpExporter.grpc().withCompression(Compression.GZIP));
        assertThat(exporter(Map.of(OtlpEnv.COMPRESSION, "none"))).isEqualTo(OtlpExporter.grpc());
    }

    @DisplayName("a malformed variable is refused")
    @ParameterizedTest
    @CsvSource({
        "OTEL_EXPORTER_OTLP_ENDPOINT, collector:4317",
        "OTEL_EXPORTER_OTLP_ENDPOINT, '   '",
        "OTEL_EXPORTER_OTLP_PROTOCOL, carrier-pigeon",
        "OTEL_EXPORTER_OTLP_PROTOCOL, http/json",
        "OTEL_EXPORTER_OTLP_HEADERS, authorization",
        "OTEL_EXPORTER_OTLP_HEADERS, =value",
        "OTEL_EXPORTER_OTLP_HEADERS, key=%zz",
        "OTEL_EXPORTER_OTLP_TIMEOUT, 0",
        "OTEL_EXPORTER_OTLP_TIMEOUT, abc",
        "OTEL_EXPORTER_OTLP_COMPRESSION, snappy",
        "OTEL_EXPORTER_OTLP_INSECURE, maybe",
        "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE, /client.pem"
    })
    void malformedVariable(String name, String value) {
        assertThatIllegalArgumentException().isThrownBy(() -> exporter(Map.of(name, value)))
                .withMessageNotContaining("%zz");
    }
}
