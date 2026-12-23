package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.LossLedger;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.telemetry.LogThrottle;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Accounts for the telemetry a queue loses after acknowledging it. Each loss is logged, counted, and part of
/// the next flush report.
final class QueueLosses {

    private static final Logger log = LoggerFactory.getLogger(QueueLosses.class);

    private final Provenance provenance;
    private final QueueMetrics metrics;
    private final LogThrottle throttle = new LogThrottle();
    private final LossLedger ledger = new LossLedger();

    QueueLosses(Provenance provenance, QueueMetrics metrics) {
        this.provenance = provenance;
        this.metrics = metrics;
    }

    /// Records what an overflow policy discarded, for the report alone. Call [#tell] once the queue's lock
    /// is released, because neither the log nor the metrics may run under it.
    void dropped(long items, String reason) {
        ledger.dropped(items, () -> new IllegalStateException("telemetry " + reason));
    }

    /// Records requests that never got an answer from the destination.
    ///
    /// @param items the items of each request
    void failed(List<Long> items, Throwable cause, String reason) {
        items.forEach(count -> ledger.rejected(count, cause));
        if (!items.isEmpty()) {
            tell(items.stream().mapToLong(Long::longValue).sum(), reason);
        }
    }

    /// Records what the destination did not take of a request.
    ///
    /// @param gaveUp why a retryable rejection was not retried, or null when its kind ended the request
    void settled(long items, DeliveryResult result, @Nullable String gaveUp) {
        ledger.record(items, result);
        switch (result) {
            case DeliveryResult.Rejected rejected ->
                tell(items, (gaveUp == null ? "downstream rejected the delivery" : gaveUp) + ": " + rejected.message());
            case DeliveryResult.Partial partial when partial.rejectedItems() > 0 ->
                tell(partial.rejectedItems(), "downstream rejected part of the delivery: " + partial.message());
            case DeliveryResult.Partial _, DeliveryResult.Accepted _ -> { }
        }
    }

    /// Makes the next report a failure although no telemetry is lost.
    void interrupted(Throwable cause) {
        ledger.add(new FlushReport(0, 0, 1, cause));
    }

    /// Logs and counts a loss.
    void tell(long items, String reason) {
        throttle.warn(log).log("exporter {} ({}) lost {} items after acknowledging them: {}",
                provenance.componentId(), provenance.signal(), items, reason);
        try {
            metrics.lost(items);
        } catch (RuntimeException broken) {
            // It must not stop the worker that delivers what waits.
            log.warn("the metrics of exporter {} failed", provenance.componentId(), broken);
        }
    }

    /// Hands over the losses since the last call.
    FlushReport take() {
        return ledger.take();
    }
}
