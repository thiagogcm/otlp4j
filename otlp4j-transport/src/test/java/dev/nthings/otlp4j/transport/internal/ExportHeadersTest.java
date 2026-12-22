package dev.nthings.otlp4j.transport.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Per-export header resolution")
class ExportHeadersTest {

    private static final ClientMetadata NO_CLIENT = ClientMetadata.empty();

    private static ClientMetadata client(Map<String, List<String>> headers) {
        return new ClientMetadata(Optional.empty(), headers);
    }

    @DisplayName("overlays the supplier over the static headers, supplier winning per name in any case")
    @Test
    void supplierOverlaysStaticHeaders() {
        var config = OtlpExporterConfig.builder()
                .addHeader("x-region", "eu")
                .addHeader("Authorization", "Bearer stale")
                .headers(() -> Map.of("AUTHORIZATION", "Bearer fresh"))
                .build();

        assertThat(ExportHeaders.resolve(config, NO_CLIENT)).containsOnly(
                Map.entry("x-region", List.of("eu")), Map.entry("authorization", List.of("Bearer fresh")));
    }

    @DisplayName("evaluates the supplier on each call (rotating credential)")
    @Test
    void reevaluatesSupplier() {
        var counter = new AtomicInteger();
        var config = OtlpExporterConfig.builder()
                .headers(() -> Map.of("authorization", "Bearer " + counter.incrementAndGet()))
                .build();

        assertThat(ExportHeaders.resolve(config, NO_CLIENT)).containsEntry("authorization", List.of("Bearer 1"));
        assertThat(ExportHeaders.resolve(config, NO_CLIENT)).containsEntry("authorization", List.of("Bearer 2"));
    }

    @DisplayName("a supplier injecting an invalid header fails the resolve")
    @Test
    void invalidSupplierHeaderFails() {
        var injectedValue = OtlpExporterConfig.builder().headers(() -> Map.of("evil", "a\r\nb")).build();
        assertThatThrownBy(() -> ExportHeaders.resolve(injectedValue, NO_CLIENT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("evil");

        var invalidName = OtlpExporterConfig.builder().headers(() -> Map.of("bad name", "v")).build();
        assertThatThrownBy(() -> ExportHeaders.resolve(invalidName, NO_CLIENT))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("a forwarded header wins over the configured value, which stands in when the client sent none")
    @Test
    void configuredValueIsTheDefaultOfAForwardedHeader() {
        var config = OtlpExporterConfig.builder()
                .addHeader("X-Tenant", "shared")
                .forwardHeaders("X-Tenant")
                .build();

        assertThat(ExportHeaders.resolve(config, client(Map.of("x-tenant", List.of("acme")))))
                .containsOnly(Map.entry("x-tenant", List.of("acme")));
        assertThat(ExportHeaders.resolve(config, client(Map.of("x-request", List.of("1")))))
                .containsOnly(Map.entry("x-tenant", List.of("shared")));
    }
}
