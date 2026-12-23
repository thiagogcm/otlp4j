package dev.nthings.otlp4j.core.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ConsumerTypesTest {

    @Test
    @DisplayName("client metadata defensively copies its headers")
    void clientMetadata() {
        var headers = new HashMap<String, List<String>>();
        var tenantValues = new ArrayList<>(List.of("acme"));
        headers.put("x-tenant", tenantValues);
        var metadata = new ClientMetadata(headers);
        headers.put("x-added", List.of("late"));
        assertThat(metadata.headers()).containsOnlyKeys("x-tenant");

        tenantValues.add("mutated");
        assertThat(metadata.headers().get("x-tenant")).containsExactly("acme");
    }

    @Test
    @DisplayName("a client header is found whatever the case it was sent or asked for in")
    void clientHeaderNamesAreCaseInsensitive() {
        var metadata = new ClientMetadata(Map.of("X-Tenant", List.of("acme")));

        assertThat(metadata.header("x-tenant")).containsExactly("acme");
        assertThat(metadata.header("X-TENANT")).containsExactly("acme");
    }

    @Test
    @DisplayName("a deadline measures remaining time and expiry against a clock")
    void deadline() {
        var now = Instant.parse("2026-07-06T00:00:00Z");
        var clock = Clock.fixed(now, ZoneOffset.UTC);

        var deadline = Deadline.after(Duration.ofSeconds(30), clock);
        assertThat(deadline.at()).isEqualTo(now.plusSeconds(30));
        assertThat(deadline.remaining(clock)).isEqualTo(Duration.ofSeconds(30));
        assertThat(deadline.isExpired(clock)).isFalse();

        var later = Clock.fixed(now.plusSeconds(31), ZoneOffset.UTC);
        assertThat(deadline.isExpired(later)).isTrue();
        assertThat(deadline.remaining(later)).isNegative();
    }
}
