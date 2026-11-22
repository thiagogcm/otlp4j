package dev.nthings.otlp4j.core.result;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/// The losses a buffering component has accepted ownership of and not yet reported.
///
/// A component records each loss after acknowledgement as it happens. A flush that completes takes the
/// ledger's contents into its [FlushReport], which empties it; a flush that fails or times out takes
/// nothing, so the next flush or the shutdown reports those losses. Every loss is therefore reported
/// exactly once, however flushes overlap or time out. A loss recorded while a flush is completing may
/// be reported by that flush or by the next one.
///
/// Thread-safe.
public final class LossLedger {

    private long rejectedItems;
    private long droppedItems;
    private long failedBatches;
    private @Nullable Throwable firstFailure;

    /// Records the outcome of one delivered batch of `items` items: a whole rejection counts every item
    /// and the batch, a partial success its rejected items. An acceptance records nothing.
    ///
    /// @param items  the batch's item count
    /// @param result the downstream outcome
    public void record(long items, DeliveryResult result) {
        switch (result) {
            case DeliveryResult.Accepted ignored -> { }
            case DeliveryResult.Partial partial -> add(new FlushReport(partial.rejectedItems(), 0, 0, null));
            case DeliveryResult.Rejected rejected -> add(new FlushReport(items, 0, 1,
                    rejected.cause() != null ? rejected.cause() : new IllegalStateException(rejected.message())));
        }
    }

    /// Records a whole batch of `items` items that failed with `cause`.
    ///
    /// @param items the batch's item count
    /// @param cause why the batch was lost
    public void rejected(long items, Throwable cause) {
        add(new FlushReport(items, 0, 1, Objects.requireNonNull(cause, "cause")));
    }

    /// Records a batch of `items` items discarded by an overflow policy.
    ///
    /// @param items the batch's item count
    /// @param cause why the batch was discarded
    public void dropped(long items, Throwable cause) {
        add(new FlushReport(0, items, 1, Objects.requireNonNull(cause, "cause")));
    }

    /// Adds `report` to the unreported losses, for an owner returning a report it could not deliver.
    ///
    /// @param report the losses to keep
    public synchronized void add(FlushReport report) {
        Objects.requireNonNull(report, "report");
        rejectedItems = Math.addExact(rejectedItems, report.rejectedItems());
        droppedItems = Math.addExact(droppedItems, report.droppedItems());
        failedBatches = Math.addExact(failedBatches, report.failedBatches());
        if (firstFailure == null) {
            firstFailure = report.firstFailure();
        }
    }

    /// Returns every loss recorded since the last take and empties the ledger.
    ///
    /// @return the unreported losses, empty when there are none
    public synchronized FlushReport take() {
        var report = new FlushReport(rejectedItems, droppedItems, failedBatches, firstFailure);
        rejectedItems = 0;
        droppedItems = 0;
        failedBatches = 0;
        firstFailure = null;
        return report;
    }
}
