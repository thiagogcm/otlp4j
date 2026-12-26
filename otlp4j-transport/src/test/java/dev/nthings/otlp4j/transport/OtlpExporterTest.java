package dev.nthings.otlp4j.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("OTLP exporter settings")
class OtlpExporterTest {

    @DisplayName("a URL decides the host, the port, the prefix, and whether to use TLS")
    @ParameterizedTest
    @CsvSource({
        "http://collector, http://collector:80",
        "https://ingest.example.com, https://ingest.example.com:443",
        "http://collector:8080, http://collector:8080",
        "https://collector:4318/otlp/, https://collector:4318/otlp",
        "https://[::1]/otlp, https://[::1]:443/otlp"
    })
    void aUrlDecidesTheEndpoint(String url, String endpoint) {
        assertThat(OtlpExporter.grpc(url).endpoint()).isEqualTo(endpoint);
        assertThat(OtlpExporter.http(url).endpoint()).isEqualTo(endpoint);
    }

    @DisplayName("a URL without a usable scheme or host is refused")
    @ParameterizedTest
    @ValueSource(strings = {"collector:4317", "ftp://collector", "   "})
    void malformedUrl(String url) {
        assertThatIllegalArgumentException().isThrownBy(() -> OtlpExporter.grpc(url));
    }

    @DisplayName("its description leaves out the headers, which can carry credentials")
    @Test
    void theDescriptionHidesHeaders() {
        assertThat(OtlpExporter.grpc("https://collector:4317").withHeader("api-key", "secret").toString())
                .doesNotContain("secret");
    }
}
