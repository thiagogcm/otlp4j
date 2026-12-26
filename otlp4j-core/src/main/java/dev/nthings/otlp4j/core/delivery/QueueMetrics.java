package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.delivery.storage.QueueId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.LogThrottle;
import java.util.Map;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// The `otlp4j.exporter.queue.*` instruments of one queue. It logs what they throw, because they must not stop
/// the worker that delivers what waits.
final class QueueMetrics {

    private static final Logger log = LoggerFactory.getLogger(QueueMetrics.class);

    private final LogThrottle throttle = new LogThrottle();
    private final GatewayMetrics metrics;
    private final Map<String, String> attributes;
    private final GatewayMetrics.LongCounter refused;
    private final GatewayMetrics.LongCounter lost;
    private final GatewayMetrics.DurationHistogram wait;

    QueueMetrics(GatewayMetrics metrics, QueueId id) {
        this.metrics = metrics;
        this.attributes = GatewayMetrics.attributes(id.exporter(), id.signal());
        this.refused = metrics.counter("otlp4j.exporter.queue.refused.items", "{item}",
                "items an exporter queue refused to its sender", attributes);
        this.lost = metrics.counter("otlp4j.exporter.queue.lost.items", "{item}",
                "items an exporter queue acknowledged and then lost", attributes);
        this.wait = metrics.durationHistogram("otlp4j.exporter.queue.wait.duration",
                "time the oldest payload of a batch waited for its first delivery", attributes);
    }

    void refused(long items) {
        refused.add(items);
    }

    void lost(long items) {
        try {
            lost.add(items);
        } catch (RuntimeException broken) {
            failed(broken);
        }
    }

    void waited(long nanos) {
        try {
            wait.record(nanos);
        } catch (RuntimeException broken) {
            failed(broken);
        }
    }

    private void failed(RuntimeException broken) {
        throttle.warn(log).setCause(broken).log("the metrics {} failed", attributes);
    }

    /// Reports the bytes the queue holds until the registration is closed.
    GatewayMetrics.Registration heldBytes(LongSupplier bytes) {
        return metrics.gauge("otlp4j.exporter.queue.bytes", "By",
                "what the telemetry an exporter queue acknowledged and has not yet delivered or given up counts "
                        + "against its capacity",
                attributes, bytes);
    }
}
