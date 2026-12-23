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
        registry.counter("otlp4j.exporter.queue.lost.items", "{item}", "lost", Map.of("otlp4j.component", "otlp")).add(2);
        registry.counter("otlp4j.exporter.queue.lost.items", "{item}", "lost", Map.of("otlp4j.component", "otlp")).add(3);
        registry.counter("otlp4j.exporter.queue.lost.items", "{item}", "lost", Map.of("otlp4j.component", "otlp/2")).add(1);

        assertThat(registry.snapshot()).containsExactly(
                Map.entry("otlp4j.exporter.queue.lost.items{otlp4j.component=otlp/2}", 1L),
                Map.entry("otlp4j.exporter.queue.lost.items{otlp4j.component=otlp}", 5L));
    }

    @DisplayName("closing a replaced gauge registration does not remove its replacement")
    @Test
    void gaugeCloseIsValueScoped() {
        var registry = new LoggingGatewayMetrics();
        var older = registry.gauge("otlp4j.exporter.queue.bytes", "By", "size", Map.of(), () -> 1L);
        var newer = registry.gauge("otlp4j.exporter.queue.bytes", "By", "size", Map.of(), () -> 2L);

        older.close();
        assertThat(registry.snapshot()).containsExactly(Map.entry("otlp4j.exporter.queue.bytes{}", 2L));
        newer.close();
        assertThat(registry.snapshot()).isEmpty();
    }
}
