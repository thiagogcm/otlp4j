package dev.nthings.otlp4j.transport.internal.client;

import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.nthings.otlp4j.transport.OtlpExporter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("Header validation")
class HeadersTest {

    @DisplayName("a header that describes the received message cannot be forwarded")
    @ParameterizedTest
    @ValueSource(strings = {"Content-Encoding", "content-type", "grpc-timeout", "te"})
    void messageHeadersCannotBeForwarded(String name) {
        var exporter = OtlpExporter.grpc();

        assertThatIllegalArgumentException().isThrownBy(() -> exporter.withForwardedHeaders("x-tenant", name));
    }

    @DisplayName("a value that could inject a header or cannot be sent is refused without repeating it")
    @ParameterizedTest
    @ValueSource(strings = {"Bearer secret\n", "secret\r\nx-admin: true", "secret-propriétaire"})
    void invalidValue(String value) {
        var exporter = OtlpExporter.grpc();

        assertThatIllegalArgumentException().isThrownBy(() -> exporter.withHeader("authorization", value))
                .withMessageNotContaining("secret");
    }
}
