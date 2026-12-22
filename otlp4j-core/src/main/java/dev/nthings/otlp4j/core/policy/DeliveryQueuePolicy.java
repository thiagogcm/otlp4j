package dev.nthings.otlp4j.core.policy;

import org.jspecify.annotations.Nullable;

/// The policy of a bounded delivery queue in front of a consumer: how many bytes it may hold, how many
/// consumers drain it, what it does when it is full, how it merges what waits in it, and whether it keeps
/// its payloads in memory or on disk.
///
/// The capacity covers everything the queue has acknowledged and not finished with: payloads waiting
/// for a consumer, in a batch being delivered, and in a batch waiting out a redelivery backoff. It is
/// therefore the bound on the telemetry the queue keeps while a destination is down, in memory or, with
/// `persistence`, on disk. A payload larger than the whole capacity can never be admitted and is refused
/// permanently.
///
/// @param capacityBytes the most bytes the queue holds, at least one
/// @param numConsumers  the number of draining consumers, at least one
/// @param overflow      the behaviour when a payload does not fit
/// @param batch         how waiting payloads are merged, or null to deliver each payload as it arrived
/// @param persistence   where payloads are kept on disk, or null to keep them in memory
public record DeliveryQueuePolicy(
        long capacityBytes,
        int numConsumers,
        OverflowPolicy overflow,
        @Nullable BatchPolicy batch,
        @Nullable PersistencePolicy persistence) {

    private static final DeliveryQueuePolicy DEFAULT =
            new DeliveryQueuePolicy(64L * 1024 * 1024, 10, OverflowPolicy.FAIL, BatchPolicy.defaults(), null);

    /// Validates the sizes and overflow policy.
    public DeliveryQueuePolicy {
        if (capacityBytes < 1) {
            throw new IllegalArgumentException("capacityBytes must be >= 1, got " + capacityBytes);
        }
        if (numConsumers < 1) {
            throw new IllegalArgumentException("numConsumers must be >= 1, got " + numConsumers);
        }
        if (overflow == null) {
            throw new IllegalArgumentException("overflow must be non-null");
        }
        if (batch != null && batch.maxBytes() > capacityBytes) {
            throw new IllegalArgumentException("batch.maxBytes must be <= capacityBytes, got "
                    + batch.maxBytes() + " > " + capacityBytes);
        }
    }

    /// The default queue: 64 MiB in memory, ten consumers, the default batching, and a retryable refusal
    /// of a payload that does not fit (`FAIL`).
    ///
    /// @return the default delivery queue policy
    public static DeliveryQueuePolicy defaults() {
        return DEFAULT;
    }
}
