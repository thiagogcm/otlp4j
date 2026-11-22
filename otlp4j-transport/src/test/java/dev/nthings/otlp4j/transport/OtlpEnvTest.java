package dev.nthings.otlp4j.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/// Drives the package-private [OtlpExporterConfig.Builder#fromEnvironment] seam with a
/// map-backed lookup, so the suite exercises env parsing without touching process environment.
@DisplayName("OTLP environment configuration")
class OtlpEnvTest {

    private static OtlpExporterConfig fromEnv(Map<String, String> env) {
        return OtlpExporterConfig.builder().fromEnvironment(env::get).build();
    }

    @DisplayName("http endpoint maps to host/port with plaintext TLS")
    @Test
    void httpEndpoint() {
        var cfg = fromEnv(Map.of(OtlpEnv.ENDPOINT, "http://collector:4318"));

        assertThat(cfg.host()).isEqualTo("collector");
        assertThat(cfg.port()).isEqualTo(4318);
        assertThat(cfg.tls()).isEqualTo(Tls.disabled());
    }

    @DisplayName("https endpoint without cert vars uses system trust")
    @Test
    void httpsEndpointSystemTrust() {
        var cfg = fromEnv(Map.of(OtlpEnv.ENDPOINT, "https://collector:4317"));

        assertThat(cfg.tls()).isEqualTo(Tls.systemTrust());
    }

    @DisplayName("a portless endpoint takes its scheme's default port, not the builder's seed")
    @ParameterizedTest
    @CsvSource({
        "http://collector, 80", "https://collector, 443",
        "http://collector:8080, 8080", "https://collector:443, 443",
        "https://collector/otlp, 443", "http://collector/otlp, 80",
        "https://[::1], 443", "http://[::1], 80"
    })
    void endpointPortFollowsScheme(String url, int expected) {
        assertThat(OtlpExporterConfig.builder().fromEnvironment(Map.of(OtlpEnv.ENDPOINT, url)::get)
                .build().port()).isEqualTo(expected);
        assertThat(OtlpExporterConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF).fromEnvironment(Map.of(OtlpEnv.ENDPOINT, url)::get)
                .build().port()).isEqualTo(expected);
    }

    @DisplayName("a portless IPv6 endpoint is unwrapped and gets the scheme's port")
    @Test
    void portlessIpv6Endpoint() {
        var cfg = fromEnv(Map.of(OtlpEnv.ENDPOINT, "https://[::1]"));

        assertThat(cfg.host()).isEqualTo("::1");
        assertThat(cfg.port()).isEqualTo(443);
    }

    @DisplayName("a portless endpoint with a path keeps the path and takes the scheme's port")
    @Test
    void portlessEndpointWithPath() {
        var cfg = fromEnv(Map.of(OtlpEnv.ENDPOINT, "https://collector/otlp"));

        assertThat(cfg.host()).isEqualTo("collector");
        assertThat(cfg.port()).isEqualTo(443);
        assertThat(cfg.path()).isEqualTo("/otlp");
    }

    @DisplayName("an explicit port wins over a portless env endpoint")
    @Test
    void explicitPortBeatsPortlessEnvEndpoint() {
        var env = Map.of(OtlpEnv.ENDPOINT, "https://collector");

        assertThat(OtlpExporterConfig.builder().port(9999).fromEnvironment(env::get).build().port())
                .isEqualTo(9999);
        assertThat(OtlpExporterConfig.builder().fromEnvironment(env::get).port(9999).build().port())
                .isEqualTo(9999);
    }

    @DisplayName("without an endpoint the builder's seed port is unchanged")
    @Test
    void noEndpointKeepsSeedPort() {
        assertThat(OtlpExporterConfig.builder().fromEnvironment(Map.<String, String>of()::get).build().port())
                .isEqualTo(4317);
        assertThat(OtlpExporterConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF).fromEnvironment(Map.of(OtlpEnv.INSECURE, "true")::get)
                .build().port()).isEqualTo(4318);
    }

    @DisplayName("a scheme-less, bad-scheme, or blank endpoint is rejected")
    @Test
    void endpointRejections() {
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.ENDPOINT, "collector:4317")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.ENDPOINT, "ftp://collector")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.ENDPOINT, "   ")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("an empty endpoint value is treated as unset")
    @Test
    void emptyEndpointIsUnset() {
        var cfg = fromEnv(Map.of(OtlpEnv.ENDPOINT, ""));

        assertThat(cfg.host()).isEqualTo("localhost");
        assertThat(cfg.port()).isEqualTo(4317);
    }

    @DisplayName("an IPv6 endpoint host is unwrapped from its brackets")
    @Test
    void ipv6Endpoint() {
        var cfg = fromEnv(Map.of(OtlpEnv.ENDPOINT, "https://[::1]:4317"));

        assertThat(cfg.host()).isEqualTo("::1");
        assertThat(cfg.port()).isEqualTo(4317);
        assertThat(cfg.tls()).isEqualTo(Tls.systemTrust());
    }

    @DisplayName("https + CERTIFICATE trusts that CA file")
    @Test
    void httpsWithCertificate() {
        var cfg = fromEnv(Map.of(
                OtlpEnv.ENDPOINT, "https://collector:4317",
                OtlpEnv.CERTIFICATE, "/ca.pem"));

        assertThat(cfg.tls()).isEqualTo(Tls.trust(Path.of("/ca.pem")));
    }

    @DisplayName("https + client cert/key (and CA) builds mutual TLS")
    @Test
    void httpsWithClientCertKey() {
        var cfg = fromEnv(Map.of(
                OtlpEnv.ENDPOINT, "https://collector:4317",
                OtlpEnv.CLIENT_CERTIFICATE, "/client.pem",
                OtlpEnv.CLIENT_KEY, "/client.key",
                OtlpEnv.CERTIFICATE, "/ca.pem"));

        assertThat(cfg.tls())
                .isEqualTo(Tls.custom(Path.of("/client.pem"), Path.of("/client.key"), Path.of("/ca.pem")));
    }

    @DisplayName("a client certificate without its key is rejected")
    @Test
    void clientCertWithoutKeyRejected() {
        assertThatThrownBy(() -> fromEnv(Map.of(
                        OtlpEnv.ENDPOINT, "https://collector:4317",
                        OtlpEnv.CLIENT_CERTIFICATE, "/client.pem")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("cert vars on an http endpoint are ignored (plaintext wins)")
    @Test
    void certVarsIgnoredOnHttp() {
        var cfg = fromEnv(Map.of(
                OtlpEnv.ENDPOINT, "http://collector:4317",
                OtlpEnv.CERTIFICATE, "/ca.pem"));

        assertThat(cfg.tls()).isEqualTo(Tls.disabled());
    }

    @DisplayName("a CERTIFICATE without any endpoint enables TLS as an independent input")
    @Test
    void certificateWithoutEndpointEnablesTrust() {
        var cfg = fromEnv(Map.of(OtlpEnv.CERTIFICATE, "/ca.pem"));

        assertThat(cfg.host()).isEqualTo("localhost"); // endpoint untouched
        assertThat(cfg.tls()).isEqualTo(Tls.trust(Path.of("/ca.pem")));
    }

    @DisplayName("client cert/key without any endpoint builds mutual TLS as an independent input")
    @Test
    void clientCertWithoutEndpointEnablesMutualTls() {
        var cfg = fromEnv(Map.of(
                OtlpEnv.CLIENT_CERTIFICATE, "/client.pem",
                OtlpEnv.CLIENT_KEY, "/client.key"));

        assertThat(cfg.tls())
                .isEqualTo(Tls.custom(Path.of("/client.pem"), Path.of("/client.key"), null));
    }

    @DisplayName("INSECURE=true forces plaintext, overriding cert material")
    @Test
    void insecureForcesPlaintext() {
        var cfg = fromEnv(Map.of(
                OtlpEnv.INSECURE, "true",
                OtlpEnv.CERTIFICATE, "/ca.pem"));

        assertThat(cfg.tls()).isEqualTo(Tls.disabled());
    }

    @DisplayName("INSECURE is ignored when an endpoint scheme decides (https wins)")
    @Test
    void insecureIgnoredWhenEndpointScheme() {
        var cfg = fromEnv(Map.of(
                OtlpEnv.ENDPOINT, "https://collector:4317",
                OtlpEnv.INSECURE, "true"));

        assertThat(cfg.tls()).isEqualTo(Tls.systemTrust());
    }

    @DisplayName("INSECURE=false with no endpoint or certs leaves the default plaintext")
    @Test
    void insecureFalseIsNoOp() {
        assertThat(fromEnv(Map.of(OtlpEnv.INSECURE, "false")).tls()).isEqualTo(Tls.disabled());
    }

    @DisplayName("a non-boolean INSECURE value is rejected")
    @Test
    void insecureRejectsNonBoolean() {
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.INSECURE, "maybe")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("an https endpoint path prefix is captured and normalized")
    @Test
    void endpointPathPrefix() {
        assertThat(fromEnv(Map.of(OtlpEnv.ENDPOINT, "https://collector:4318/otlp")).path())
                .isEqualTo("/otlp");
        // a trailing slash is trimmed
        assertThat(fromEnv(Map.of(OtlpEnv.ENDPOINT, "https://collector:4318/otlp/")).path())
                .isEqualTo("/otlp");
        // a bare root path is no prefix
        assertThat(fromEnv(Map.of(OtlpEnv.ENDPOINT, "https://collector:4318/")).path())
                .isEmpty();
        // no path is no prefix
        assertThat(fromEnv(Map.of(OtlpEnv.ENDPOINT, "https://collector:4318")).path())
                .isEmpty();
    }

    @DisplayName("headers parse in order and percent-decode values, leaving '+' literal")
    @Test
    void headers() {
        var cfg = fromEnv(Map.of(OtlpEnv.HEADERS, " authorization=Bearer%20xyz , x-tenant=a+b "));

        assertThat(cfg.headers())
                .containsExactly(Map.entry("authorization", "Bearer xyz"), Map.entry("x-tenant", "a+b"));
    }

    @DisplayName("env headers fill unset keys but never override explicit ones")
    @Test
    void headersMerge() {
        var merged = OtlpExporterConfig.builder()
                .addHeader("authorization", "Bearer keep-me")
                .addHeader("x-tenant", "old")
                .fromEnvironment(Map.of(OtlpEnv.HEADERS, "x-tenant=new,x-trace=on")::get)
                .build();

        assertThat(merged.headers())
                .containsEntry("authorization", "Bearer keep-me") // unrelated key preserved
                .containsEntry("x-tenant", "old") // explicit wins per key; env does not override
                .containsEntry("x-trace", "on"); // env-only key filled
    }

    @DisplayName("explicit headers win over env headers regardless of call order")
    @Test
    void explicitHeadersWinRegardlessOfOrder() {
        var cfg = OtlpExporterConfig.builder()
                .fromEnvironment(Map.of(OtlpEnv.HEADERS, "x-tenant=env,x-trace=on")::get)
                .addHeader("x-tenant", "explicit") // set after fromEnvironment(), still wins
                .build();

        assertThat(cfg.headers())
                .containsEntry("x-tenant", "explicit")
                .containsEntry("x-trace", "on");
    }

    @DisplayName("a header entry without '=' or with an empty key is rejected")
    @Test
    void malformedHeaders() {
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.HEADERS, "authorization")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.HEADERS, "=value")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("timeout parses integer milliseconds and rejects non-positive or non-numeric values")
    @Test
    void timeout() {
        assertThat(fromEnv(Map.of(OtlpEnv.TIMEOUT, "5000")).timeout().perAttempt()).isEqualTo(Duration.ofMillis(5000));
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.TIMEOUT, "0")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.TIMEOUT, "-1")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.TIMEOUT, "abc")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("compression parses gzip/none case-insensitively and rejects others")
    @Test
    void compression() {
        assertThat(fromEnv(Map.of(OtlpEnv.COMPRESSION, "gzip")).compression()).isEqualTo(Compression.GZIP);
        assertThat(fromEnv(Map.of(OtlpEnv.COMPRESSION, "GZIP")).compression()).isEqualTo(Compression.GZIP);
        assertThat(fromEnv(Map.of(OtlpEnv.COMPRESSION, "none")).compression()).isEqualTo(Compression.NONE);
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.COMPRESSION, "snappy")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("PROTOCOL=grpc selects gRPC on its default port")
    @Test
    void protocolGrpcSelectsGrpc() {
        assertThat(fromEnv(Map.of(OtlpEnv.PROTOCOL, "grpc"))).isEqualTo(OtlpExporterConfig.builder().build());
    }

    @DisplayName("PROTOCOL=http/protobuf selects OTLP/HTTP on port 4318, case-insensitively")
    @Test
    void protocolHttpProtobufSelectsHttp() {
        var expected = OtlpExporterConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF).build();

        assertThat(fromEnv(Map.of(OtlpEnv.PROTOCOL, "http/protobuf"))).isEqualTo(expected);
        assertThat(fromEnv(Map.of(OtlpEnv.PROTOCOL, "HTTP/PROTOBUF"))).isEqualTo(expected);
        assertThat(expected.port()).isEqualTo(4318);
    }

    @DisplayName("PROTOCOL keeps an endpoint's own port and yields to an explicit protocol")
    @Test
    void protocolYieldsToExplicitSettings() {
        var env = Map.of(OtlpEnv.PROTOCOL, "http/protobuf", OtlpEnv.ENDPOINT, "http://collector:9000");

        var fromEnvOnly = fromEnv(env);
        var explicit = OtlpExporterConfig.builder().protocol(OtlpProtocol.GRPC).fromEnvironment(env::get).build();

        assertThat(fromEnvOnly.protocol()).isEqualTo(OtlpProtocol.HTTP_PROTOBUF);
        assertThat(fromEnvOnly.port()).isEqualTo(9000);
        assertThat(explicit.protocol()).isEqualTo(OtlpProtocol.GRPC);
    }

    @DisplayName("PROTOCOL=http/json is rejected: this gateway is protobuf-only")
    @Test
    void protocolHttpJsonRejected() {
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.PROTOCOL, "http/json")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("http/json");
    }

    @DisplayName("a malformed PROTOCOL value is rejected")
    @Test
    void protocolMalformedRejected() {
        assertThatThrownBy(() -> fromEnv(Map.of(OtlpEnv.PROTOCOL, "carrier-pigeon")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("an empty environment leaves every built-in default intact")
    @Test
    void emptyEnvIsDefaults() {
        assertThat(fromEnv(Map.of())).isEqualTo(OtlpExporterConfig.builder().build());
    }

    @DisplayName("explicit setters after fromEnvironment() override the environment")
    @Test
    void builderWinsAfterEnv() {
        var cfg = OtlpExporterConfig.builder()
                .fromEnvironment(Map.of(OtlpEnv.ENDPOINT, "http://collector:4317")::get)
                .endpoint("override", 9999)
                .build();

        assertThat(cfg.host()).isEqualTo("override");
        assertThat(cfg.port()).isEqualTo(9999);
    }

    @DisplayName("explicit setters win over the environment even when called before fromEnvironment()")
    @Test
    void settersWinRegardlessOfOrder() {
        var cfg = OtlpExporterConfig.builder()
                .endpoint("pre", 1)
                .fromEnvironment(Map.of(OtlpEnv.ENDPOINT, "http://collector:4317")::get)
                .build();

        assertThat(cfg.host()).isEqualTo("pre");
        assertThat(cfg.port()).isEqualTo(1);
    }

    @DisplayName("env fills only the fields the caller left unset (lowest precedence, per field)")
    @Test
    void envIsLowestPrecedencePerField() {
        // Port is set explicitly; the env endpoint still supplies host and TLS but not the port.
        var cfg = OtlpExporterConfig.builder()
                .port(9999)
                .fromEnvironment(Map.of(OtlpEnv.ENDPOINT, "https://collector:4317")::get)
                .build();

        assertThat(cfg.port()).isEqualTo(9999); // explicit port kept
        assertThat(cfg.host()).isEqualTo("collector"); // env host filled
        assertThat(cfg.tls()).isEqualTo(Tls.systemTrust()); // env TLS filled
    }

    @DisplayName("a malformed env value fails fast even when that field was set explicitly")
    @Test
    void malformedEnvFailsFastEvenWhenExplicit() {
        assertThatThrownBy(() -> OtlpExporterConfig.builder()
                        .timeout(Duration.ofSeconds(1))
                        .fromEnvironment(Map.of(OtlpEnv.TIMEOUT, "abc")::get)
                        .build())
                .isInstanceOf(IllegalArgumentException.class);
    }
}
