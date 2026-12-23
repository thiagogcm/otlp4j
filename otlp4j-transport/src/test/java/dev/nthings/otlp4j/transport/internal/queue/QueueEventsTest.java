package dev.nthings.otlp4j.transport.internal.queue;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Exporter queue self-observability")
class QueueEventsTest {

    private static final ComponentId EXPORTER = ComponentId.parse("otlp/out");

    private static final String QUEUE_BYTES = "otlp4j.exporter.queue.bytes";

    private static final Provenance PROV = new Provenance(EXPORTER, ComponentKind.EXPORTER, TRACES);

    private final RecordingGatewayMetrics registry = new RecordingGatewayMetrics();

    @DisplayName("each queue reports refusals, losses and size under its exporter and signal")
    @Test
    void eachQueueReportsUnderItsExporterAndSignal() {
        var traces = new QueueEvents(EXPORTER, TRACES, registry);
        var metrics = new QueueEvents(EXPORTER, METRICS, registry);
        var tracesBytes = new AtomicLong(3);

        traces.refused(4, DeliveryResult.shuttingDown("stopping", PROV));
        traces.lost(7, "given up");
        metrics.lost(2, "given up");
        var tracesGauge = traces.size(tracesBytes::get);
        var metricsGauge = metrics.size(() -> 5);

        var tracesSeries = GatewayMetrics.attributes(EXPORTER, TRACES);
        assertThat(registry.counterValue("otlp4j.exporter.queue.refused.items", tracesSeries)).isEqualTo(4);
        assertThat(registry.counterValue("otlp4j.exporter.queue.lost.items", tracesSeries)).isEqualTo(7);
        assertThat(registry.counterValue("otlp4j.exporter.queue.lost.items")).isEqualTo(9);
        assertThat(registry.gaugeValue(QUEUE_BYTES, tracesSeries)).isEqualTo(3);
        assertThat(registry.gaugeValue(QUEUE_BYTES)).isEqualTo(8);

        tracesGauge.close();
        assertThat(registry.gaugeValue(QUEUE_BYTES, tracesSeries)).isZero();
        assertThat(registry.gaugeValue(QUEUE_BYTES)).isEqualTo(5);
        metricsGauge.close();
    }
}
