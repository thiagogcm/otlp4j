package dev.nthings.otlp4j.core.policy;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/// The limits and behavior of a delivery queue.
///
/// The capacity covers everything the queue has acknowledged and not finished with, whether it waits, is being
/// delivered, or waits to be delivered again. It therefore bounds what the queue holds while a destination is
/// down. A payload larger than the capacity is refused permanently.
///
/// @param capacityBytes the most bytes the queue holds, at least one
/// @param numConsumers  how many requests are delivered at a time, at least one
/// @param overflow      what happens to a payload that does not fit
/// @param batch         how waiting payloads are merged, or null to deliver each as it arrived
/// @param persistence   where payloads are kept on disk, or null to keep them in memory
public record DeliveryQueuePolicy(
        long capacityBytes,
        int numConsumers,
        OverflowPolicy overflow,
        @Nullable BatchPolicy batch,
        @Nullable PersistencePolicy persistence) {

    private static final DeliveryQueuePolicy DEFAULT =
            new DeliveryQueuePolicy(64L * 1024 * 1024, 10, OverflowPolicy.FAIL, BatchPolicy.defaults(), null);

    /// Rejects values out of range.
    public DeliveryQueuePolicy {
        if (capacityBytes < 1) {
            throw new IllegalArgumentException("capacityBytes must be >= 1, got " + capacityBytes);
        }
        if (numConsumers < 1) {
            throw new IllegalArgumentException("numConsumers must be >= 1, got " + numConsumers);
        }
        Objects.requireNonNull(overflow, "overflow");
        if (batch != null && batch.maxBytes() > capacityBytes) {
            throw new IllegalArgumentException("batch.maxBytes must be <= capacityBytes, got "
                    + batch.maxBytes() + " > " + capacityBytes);
        }
    }

    /// 64 MiB in memory, ten requests at a time, the default batching, and [OverflowPolicy#FAIL].
    public static DeliveryQueuePolicy defaults() {
        return DEFAULT;
    }
}
