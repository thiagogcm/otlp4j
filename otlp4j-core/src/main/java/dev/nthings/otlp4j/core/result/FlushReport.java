package dev.nthings.otlp4j.core.result;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/// The telemetry that was lost since the last report.
///
/// @param rejectedItems items the destination rejected
/// @param droppedItems  items a full queue dropped
/// @param failedBatches whole batches that were lost
/// @param firstFailure  what caused the first loss, if known; later causes are not kept
public record FlushReport(
        long rejectedItems,
        long droppedItems,
        long failedBatches,
        @Nullable Throwable firstFailure) {

    private static final FlushReport EMPTY = new FlushReport(0, 0, 0, null);

    public FlushReport {
        if (rejectedItems < 0) {
            throw new IllegalArgumentException("rejectedItems must be non-negative");
        }
        if (droppedItems < 0) {
            throw new IllegalArgumentException("droppedItems must be non-negative");
        }
        if (failedBatches < 0) {
            throw new IllegalArgumentException("failedBatches must be non-negative");
        }
    }

    public static FlushReport empty() {
        return EMPTY;
    }

    /// The sum of both reports, with the first failure of the two.
    public FlushReport plus(FlushReport other) {
        Objects.requireNonNull(other, "other");
        return new FlushReport(
                Math.addExact(rejectedItems, other.rejectedItems),
                Math.addExact(droppedItems, other.droppedItems),
                Math.addExact(failedBatches, other.failedBatches),
                firstFailure != null ? firstFailure : other.firstFailure);
    }

    /// Whether nothing was lost.
    public boolean isSuccess() {
        return rejectedItems == 0 && droppedItems == 0 && failedBatches == 0 && firstFailure == null;
    }
}
