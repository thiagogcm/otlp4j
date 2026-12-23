package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.LossLedger;
import java.util.List;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/// Accounts for the telemetry a queue loses after acknowledging it. Each loss goes into the next flush
/// report and to the [QueueObserver], which is where the owner logs and counts it.
final class QueueLosses {

    private static final System.Logger LOG = System.getLogger(QueueLosses.class.getName());

    private final ComponentId queue;
    private final QueueObserver observer;
    private final LossLedger ledger = new LossLedger();

    QueueLosses(ComponentId queue, QueueObserver observer) {
        this.queue = queue;
        this.observer = observer;
    }

    /// Records what an overflow policy discarded, for the report alone. Call [#tell] once the queue's lock
    /// is released, because the observer must not run under it.
    void dropped(long items, String reason) {
        ledger.dropped(items, () -> new IllegalStateException("telemetry " + reason));
    }

    /// Records requests that never got an answer from the destination, and tells the observer once.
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

    void tell(long items, String reason) {
        notify(target -> target.lost(items, reason));
    }

    /// Calls the observer. A broken instrument must not stop the worker that delivers what waits.
    void notify(Consumer<QueueObserver> event) {
        try {
            event.accept(observer);
        } catch (RuntimeException broken) {
            LOG.log(System.Logger.Level.WARNING, "the observer of delivery queue " + queue + " failed", broken);
        }
    }

    /// Hands over the losses since the last call.
    FlushReport take() {
        return ledger.take();
    }
}
