package dev.nthings.otlp4j.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.nthings.otlp4j.transport.internal.client.ExporterSettings;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@DisplayName("OTLP environment configuration")
class OtlpEnvTest {

    private static final Path CA = Path.of("/ca.pem");
    private static final Path CERTIFICATE = Path.of("/client.pem");
    private static final Path KEY = Path.of("/client.key");

    private static ExporterSettings read(Map<String, String> variables) {
        return OtlpEnv.read(variables::get).toSettings();
    }

    private static ExporterSettings grpc(Consumer<ExporterSettings.Draft> change) {
        return ExporterSettings.defaults(OtlpProtocol.GRPC).with(change);
    }

    private static ExporterSettings collector(Tls tls) {
        return grpc(draft -> {
            draft.host = "collector";
            draft.tls = tls;
        });
    }

    @DisplayName("an empty variable counts as unset")
    @Test
    void emptyVariables() {
        assertThat(read(Map.of(OtlpEnv.ENDPOINT, "", OtlpEnv.PROTOCOL, "", OtlpEnv.HEADERS, "")))
                .isEqualTo(ExporterSettings.defaults(OtlpProtocol.GRPC));
    }

    @DisplayName("the protocol decides the default port, and leaves that of an endpoint alone")
    @Test
    void protocol() {
        var http = ExporterSettings.defaults(OtlpProtocol.HTTP);

        assertThat(read(Map.of(OtlpEnv.PROTOCOL, "http/protobuf"))).isEqualTo(http);
        assertThat(read(Map.of(OtlpEnv.PROTOCOL, "http/protobuf", OtlpEnv.ENDPOINT, "http://collector:9000/otlp")))
                .isEqualTo(http.with(draft -> {
                    draft.host = "collector";
                    draft.port = 9000;
                    draft.path = "/otlp";
                }));
    }

    @DisplayName("certificates replace the system's trust for an https endpoint")
    @Test
    void certificatesOfAnHttpsEndpoint() {
        assertThat(read(Map.of(OtlpEnv.ENDPOINT, "https://collector:4317", OtlpEnv.CERTIFICATE, "/ca.pem")))
                .isEqualTo(collector(Tls.trust(CA)));
        assertThat(read(Map.of(OtlpEnv.ENDPOINT, "https://collector:4317", OtlpEnv.CERTIFICATE, "/ca.pem",
                OtlpEnv.CLIENT_CERTIFICATE, "/client.pem", OtlpEnv.CLIENT_KEY, "/client.key")))
                .isEqualTo(collector(Tls.certificate(CERTIFICATE, KEY, CA)));
    }

    @DisplayName("the scheme of an endpoint wins over certificates and the insecure flag")
    @Test
    void theSchemeWins() {
        assertThat(read(Map.of(OtlpEnv.ENDPOINT, "http://collector:4317", OtlpEnv.CERTIFICATE, "/ca.pem")))
                .isEqualTo(collector(Tls.disabled()));
        assertThat(read(Map.of(OtlpEnv.ENDPOINT, "https://collector:4317", OtlpEnv.INSECURE, "true")))
                .isEqualTo(collector(Tls.systemTrust()));
    }

    @DisplayName("without an endpoint, a certificate turns TLS on unless the insecure flag forbids it")
    @Test
    void tlsWithoutAnEndpoint() {
        assertThat(read(Map.of(OtlpEnv.CERTIFICATE, "/ca.pem")))
                .isEqualTo(grpc(draft -> draft.tls = Tls.trust(CA)));
        assertThat(read(Map.of(OtlpEnv.CERTIFICATE, "/ca.pem", OtlpEnv.INSECURE, "true")))
                .isEqualTo(ExporterSettings.defaults(OtlpProtocol.GRPC));
    }

    @DisplayName("header values are percent-decoded, leaving '+' literal")
    @Test
    void headers() {
        assertThat(read(Map.of(OtlpEnv.HEADERS, " authorization=Bearer%20xyz== , X-Tenant=a+b ")).headers())
                .containsOnly(Map.entry("authorization", "Bearer xyz=="), Map.entry("x-tenant", "a+b"));
    }

    @DisplayName("the timeout is a number of milliseconds")
    @Test
    void timeout() {
        assertThat(read(Map.of(OtlpEnv.TIMEOUT, "5000"))).isEqualTo(grpc(draft -> {
            draft.attemptTimeout = Duration.ofSeconds(5);
            draft.totalTimeout = Duration.ofSeconds(5);
        }));
    }

    @DisplayName("compression is read in any case")
    @Test
    void compression() {
        assertThat(read(Map.of(OtlpEnv.COMPRESSION, "GZIP"))).isEqualTo(
                grpc(draft -> draft.compression = Compression.GZIP));
    }

    @DisplayName("a malformed or unsupported variable is refused, without repeating a header's value")
    @ParameterizedTest
    @CsvSource({
        "OTEL_EXPORTER_OTLP_PROTOCOL, http/json",
        "OTEL_EXPORTER_OTLP_HEADERS, authorization",
        "OTEL_EXPORTER_OTLP_HEADERS, key=%zz",
        "OTEL_EXPORTER_OTLP_TIMEOUT, 10s",
        "OTEL_EXPORTER_OTLP_COMPRESSION, snappy",
        "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE, /client.pem"
    })
    void malformedVariable(String name, String value) {
        assertThatIllegalArgumentException().isThrownBy(() -> read(Map.of(name, value)))
                .withMessageNotContaining("%zz");
    }
}
