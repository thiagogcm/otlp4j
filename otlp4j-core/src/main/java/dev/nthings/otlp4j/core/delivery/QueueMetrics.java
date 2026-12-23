package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.Map;
import java.util.function.LongSupplier;

/// The `otlp4j.exporter.queue.*` instruments of one queue.
final class QueueMetrics {

    private final GatewayMetrics metrics;
    private final Map<String, String> attributes;
    private final GatewayMetrics.LongCounter refused;
    private final GatewayMetrics.LongCounter lost;

    QueueMetrics(GatewayMetrics metrics, Provenance provenance) {
        this.metrics = metrics;
        this.attributes = GatewayMetrics.attributes(provenance.componentId(), provenance.signal());
        this.refused = metrics.counter("otlp4j.exporter.queue.refused.items", "{item}",
                "items an exporter queue refused to its sender", attributes);
        this.lost = metrics.counter("otlp4j.exporter.queue.lost.items", "{item}",
                "items an exporter queue acknowledged and then lost", attributes);
    }

    void refused(long items) {
        refused.add(items);
    }

    void lost(long items) {
        lost.add(items);
    }

    /// Reports the bytes the queue holds until the registration is closed.
    GatewayMetrics.Registration heldBytes(LongSupplier bytes) {
        return metrics.gauge("otlp4j.exporter.queue.bytes", "By",
                "encoded telemetry an exporter queue acknowledged and has not yet delivered or given up",
                attributes, bytes);
    }
}
