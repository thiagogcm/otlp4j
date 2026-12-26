package dev.nthings.otlp4j.core.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ClientMetadataTest {

    @Test
    @DisplayName("a client header is found whatever the case it was sent or asked for in")
    void clientHeaderNamesAreCaseInsensitive() {
        var metadata = new ClientMetadata(Map.of("X-Tenant", List.of("acme")));

        assertThat(metadata.header("x-tenant")).containsExactly("acme");
        assertThat(metadata.header("X-TENANT")).containsExactly("acme");
    }
}
