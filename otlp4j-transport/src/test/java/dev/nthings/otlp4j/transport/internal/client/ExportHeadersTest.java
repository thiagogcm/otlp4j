package dev.nthings.otlp4j.transport.internal.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Per-export header resolution")
class ExportHeadersTest {

    private static final ClientMetadata NO_CLIENT = ClientMetadata.empty();

    private static ExporterSettings settings(Consumer<ExporterSettings.Draft> change) {
        return ExporterSettings.defaults(OtlpProtocol.GRPC).with(change);
    }

    private static ClientMetadata client(Map<String, List<String>> headers) {
        return new ClientMetadata(headers);
    }

    private static Map<String, List<String>> resolve(ExporterSettings settings, ClientMetadata client) {
        return ExportHeaders.resolve(settings, client, Map.of());
    }

    @DisplayName("overlays the supplier over the static headers, supplier winning per name in any case")
    @Test
    void supplierOverlaysStaticHeaders() {
        var settings = settings(draft -> {
            draft.headers = Map.of("x-region", "eu", "Authorization", "Bearer stale");
            draft.headerSupplier = () -> Map.of("AUTHORIZATION", "Bearer fresh");
        });

        assertThat(resolve(settings, NO_CLIENT)).containsOnly(
                Map.entry("x-region", List.of("eu")), Map.entry("authorization", List.of("Bearer fresh")));
    }

    @DisplayName("evaluates the supplier on each call (rotating credential)")
    @Test
    void reevaluatesSupplier() {
        var counter = new AtomicInteger();
        var settings = settings(draft ->
                draft.headerSupplier = () -> Map.of("authorization", "Bearer " + counter.incrementAndGet()));

        assertThat(resolve(settings, NO_CLIENT)).containsEntry("authorization", List.of("Bearer 1"));
        assertThat(resolve(settings, NO_CLIENT)).containsEntry("authorization", List.of("Bearer 2"));
    }

    @DisplayName("a supplier injecting an invalid header fails the resolve")
    @Test
    void invalidSupplierHeaderFails() {
        var injectedValue = settings(draft -> draft.headerSupplier = () -> Map.of("evil", "a\r\nb"));
        assertThatThrownBy(() -> resolve(injectedValue, NO_CLIENT))
                .cause()
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("evil");

        var invalidName = settings(draft -> draft.headerSupplier = () -> Map.of("bad name", "v"));
        assertThatThrownBy(() -> resolve(invalidName, NO_CLIENT))
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("a forwarded header wins over the settingsured value, which stands in when the client sent none")
    @Test
    void settingsuredValueIsTheDefaultOfAForwardedHeader() {
        var settings = settings(draft -> {
            draft.headers = Map.of("X-Tenant", "shared");
            draft.forwardedHeaders = Set.of("X-Tenant");
        });

        assertThat(resolve(settings, client(Map.of("x-tenant", List.of("acme")))))
                .containsOnly(Map.entry("x-tenant", List.of("acme")));
        assertThat(resolve(settings, client(Map.of("x-request", List.of("1")))))
                .containsOnly(Map.entry("x-tenant", List.of("shared")));
    }

    @DisplayName("the trace of the export replaces the one the client sent, with its vendor state")
    @Test
    void theTraceOfTheExportWins() {
        var settings = settings(draft -> draft.forwardedHeaders = Set.of("traceparent", "tracestate"));
        var sender = client(Map.of("traceparent", List.of("sender"), "tracestate", List.of("vendor=sender")));

        assertThat(ExportHeaders.resolve(settings, sender, Map.of("traceparent", "export")))
                .containsOnly(Map.entry("traceparent", List.of("export")));
    }
}
