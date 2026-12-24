package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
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

    @DisplayName("a change leaves the exporter it was made from as it was")
    @Test
    void aChangeMakesACopy() {
        var base = OtlpExporter.http("http://collector:4318").withHeader("X-Tenant", "acme");

        assertThat(base.withHeader("x-tenant", "globex")).isNotEqualTo(base)
                .isEqualTo(OtlpExporter.http("http://collector:4318").withHeader("x-tenant", "globex"));
        assertThat(base).isEqualTo(OtlpExporter.http("http://collector:4318").withHeader("x-tenant", "acme"));
    }

    @DisplayName("its description leaves out the headers, which can carry credentials")
    @Test
    void theDescriptionHidesHeaders() {
        assertThat(OtlpExporter.grpc("https://collector:4317").withHeader("api-key", "secret"))
                .hasToString("OtlpExporter(GRPC https://collector:4317)");
    }

    @DisplayName("the codec weighs any payload at the size of its request")
    @Test
    void theCodecWeighsAnyPayload() throws Exception {
        var batch = Fixtures.traceData(
                Fixtures.span("a", Span.Kind.SERVER), Fixtures.span("b", Span.Kind.CLIENT));
        var inProcess = Payload.of(batch);
        var request = ExportRequests.bytes(inProcess).toByteArray();
        var received = ExportRequests.decode(TRACES, request, WireEncoding.PROTOBUF);
        // A received payload whose batch a transform replaced.
        var replaced = received.withData(Fixtures.traceData(Fixtures.span("c", Span.Kind.SERVER)));

        var codec = OtlpPayloadCodec.of(TRACES);

        assertThat(codec.sizeOf(inProcess)).isEqualTo(request.length);
        assertThat(codec.sizeOf(received)).isEqualTo(request.length);
        assertThat(codec.sizeOf(replaced)).isEqualTo(codec.encode(replaced).remaining());
    }
}
