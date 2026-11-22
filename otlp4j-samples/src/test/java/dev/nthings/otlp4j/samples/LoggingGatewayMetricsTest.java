package dev.nthings.otlp4j.samples;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("LoggingGatewayMetrics")
class LoggingGatewayMetricsTest {

    @DisplayName("a series is its name and attributes: handles of one series share a total")
    @Test
    void handlesOfOneSeriesShareATotal() {
        var registry = new LoggingGatewayMetrics();
        registry.counter("otlp4j.batch.lost.items", "lost", Map.of("otlp4j.component", "batch")).add(2);
        registry.counter("otlp4j.batch.lost.items", "lost", Map.of("otlp4j.component", "batch")).add(3);
        registry.counter("otlp4j.batch.lost.items", "lost", Map.of("otlp4j.component", "batch/2")).add(1);

        assertThat(registry.snapshot()).containsExactly(
                Map.entry("otlp4j.batch.lost.items{otlp4j.component=batch/2}", 1L),
                Map.entry("otlp4j.batch.lost.items{otlp4j.component=batch}", 5L));
    }

    @DisplayName("closing a replaced gauge registration does not remove its replacement")
    @Test
    void gaugeCloseIsValueScoped() {
        var registry = new LoggingGatewayMetrics();
        var older = registry.gauge("otlp4j.exporter.queue.size", "depth", Map.of(), () -> 1L);
        var newer = registry.gauge("otlp4j.exporter.queue.size", "depth", Map.of(), () -> 2L);

        older.close();
        assertThat(registry.snapshot()).containsExactly(Map.entry("otlp4j.exporter.queue.size{}", 2L));
        newer.close();
        assertThat(registry.snapshot()).isEmpty();
    }
}
