package dev.nthings.otlp4j.core.result;

import java.util.Objects;
import java.util.function.Supplier;

/// The telemetry a component acknowledged, lost and has not reported yet.
///
/// A flush that completes takes the ledger's contents into its report. One that fails or runs out of time
/// takes nothing and leaves them to the next. Every loss is therefore reported exactly once, however flushes
/// overlap.
///
/// Thread-safe.
public final class LossLedger {

    private FlushReport unreported = FlushReport.empty();

    /// Records the outcome of delivering `items` items. An acceptance records nothing.
    public void record(long items, DeliveryResult result) {
        switch (result) {
            case DeliveryResult.Accepted _ -> { }
            case DeliveryResult.Partial partial -> add(partial.rejectedItems(), 0, 0, () -> null);
            case DeliveryResult.Rejected rejected -> add(items, 0, 1, () -> rejected.cause() != null
                    ? rejected.cause()
                    : new IllegalStateException(rejected.message()));
        }
    }

    /// Records a batch of `items` items that failed.
    public void rejected(long items, Throwable cause) {
        Objects.requireNonNull(cause, "cause");
        add(items, 0, 1, () -> cause);
    }

    /// Records a batch of `items` items discarded by an overflow policy.
    ///
    /// @param cause builds the reason; it is called only for the first loss, so that a burst of drops does not
    ///              build an exception each
    public void dropped(long items, Supplier<? extends Throwable> cause) {
        add(0, items, 1, Objects.requireNonNull(cause, "cause"));
    }

    /// Records the losses of a report.
    public synchronized void add(FlushReport report) {
        unreported = unreported.plus(Objects.requireNonNull(report, "report"));
    }

    /// Empties the ledger and returns what it held.
    public synchronized FlushReport take() {
        var report = unreported;
        unreported = FlushReport.empty();
        return report;
    }

    private synchronized void add(long rejected, long dropped, long batches, Supplier<? extends Throwable> cause) {
        var failure = unreported.firstFailure() == null ? cause.get() : null;
        unreported = unreported.plus(new FlushReport(rejected, dropped, batches, failure));
    }
}
