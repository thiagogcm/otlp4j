package dev.nthings.otlp4j.transport.internal.queue;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.delivery.QueueObserver;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.Map;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Logs and counts what an exporter's queue loses, refuses and recovers, because core cannot log.
final class QueueEvents implements QueueObserver {

    private static final Logger LOG = LoggerFactory.getLogger(QueueEvents.class);

    private final ComponentId id;
    private final SignalDescriptor<?> signal;
    private final GatewayMetrics telemetry;
    private final Map<String, String> attributes;
    private final GatewayMetrics.LongCounter refused;
    private final GatewayMetrics.LongCounter lost;

    QueueEvents(ComponentId id, SignalDescriptor<?> signal, GatewayMetrics telemetry) {
        this.id = id;
        this.signal = signal;
        this.telemetry = telemetry;
        this.attributes = GatewayMetrics.attributes(id, signal);
        this.refused = telemetry.counter("otlp4j.exporter.queue.refused.items", "{item}",
                "items an exporter queue refused to its sender", attributes);
        this.lost = telemetry.counter("otlp4j.exporter.queue.lost.items", "{item}",
                "items an exporter queue acknowledged and then lost", attributes);
    }

    @Override
    public void lost(long items, String reason) {
        LOG.warn("exporter {} ({}) lost {} items after acknowledging them: {}", id, signal, items, reason);
        lost.add(items);
    }

    @Override
    public void refused(long items, DeliveryResult.Rejected refusal) {
        refused.add(items);
    }

    @Override
    public void recovered(long items) {
        LOG.info("exporter {} ({}) found {} items an earlier run left on disk and is delivering them",
                id, signal, items);
    }

    @Override
    public void kept(long items) {
        LOG.info("exporter {} ({}) stopped with {} items undelivered, which stay on disk for its next start",
                id, signal, items);
    }

    @Override
    public GatewayMetrics.Registration size(LongSupplier bytes) {
        return telemetry.gauge("otlp4j.exporter.queue.bytes", "By",
                "encoded telemetry an exporter queue acknowledged and has not yet delivered or given up",
                attributes, bytes);
    }
}
