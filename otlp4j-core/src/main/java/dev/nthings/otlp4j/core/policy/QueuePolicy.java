package dev.nthings.otlp4j.core.policy;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/// The limits and behavior of an exporter queue. Start from the [#defaults()] and change what differs:
///
/// ```java
/// QueuePolicy.defaults()
///         .withCapacityBytes(256L * 1024 * 1024)
///         .withPersistence(PersistencePolicy.in(directory))
/// ```
///
/// The capacity covers everything the queue has acknowledged and not finished with, whether it waits, is being
/// delivered, or waits to be delivered again. It therefore bounds what the queue holds while a destination is
/// down. A payload counts with its size and with the few hundred bytes of heap it takes to track it, so that many
/// small ones stay within the capacity too. One that does not fit an empty queue is refused permanently.
///
/// A queue on disk also has room for no more payloads than it can track in a sixteenth of the maximum heap.
///
/// @param capacityBytes the most bytes the queue holds, at least one
/// @param consumers     how many requests are delivered at a time, at least one
/// @param overflow      what happens to a payload that does not fit
/// @param batch         how waiting payloads are merged, or null to deliver each as it arrived
/// @param redelivery    how a request that failed retryably is repeated, or null to attempt each once
/// @param persistence   where payloads are kept on disk, or null to keep them in memory
public record QueuePolicy(
        long capacityBytes,
        int consumers,
        OverflowPolicy overflow,
        @Nullable BatchPolicy batch,
        @Nullable RedeliveryPolicy redelivery,
        @Nullable PersistencePolicy persistence) {

    private static final QueuePolicy DEFAULT = new QueuePolicy(
            64L * 1024 * 1024, 10, OverflowPolicy.FAIL, BatchPolicy.defaults(), RedeliveryPolicy.defaults(), null);

    /// Rejects values out of range.
    public QueuePolicy {
        if (capacityBytes < 1) {
            throw new IllegalArgumentException("capacityBytes must be >= 1, got " + capacityBytes);
        }
        if (consumers < 1) {
            throw new IllegalArgumentException("consumers must be >= 1, got " + consumers);
        }
        Objects.requireNonNull(overflow, "overflow");
        if (batch != null && batch.maxBytes() > capacityBytes) {
            throw new IllegalArgumentException("batch.maxBytes must be <= capacityBytes, got "
                    + batch.maxBytes() + " > " + capacityBytes);
        }
    }

    /// 64 MiB in memory, ten requests at a time, the default batching and redelivery, and [OverflowPolicy#FAIL].
    public static QueuePolicy defaults() {
        return DEFAULT;
    }

    public QueuePolicy withCapacityBytes(long capacityBytes) {
        return new QueuePolicy(capacityBytes, consumers, overflow, batch, redelivery, persistence);
    }

    public QueuePolicy withConsumers(int consumers) {
        return new QueuePolicy(capacityBytes, consumers, overflow, batch, redelivery, persistence);
    }

    public QueuePolicy withOverflow(OverflowPolicy overflow) {
        return new QueuePolicy(capacityBytes, consumers, overflow, batch, redelivery, persistence);
    }

    public QueuePolicy withBatch(BatchPolicy batch) {
        return new QueuePolicy(capacityBytes, consumers, overflow,
                Objects.requireNonNull(batch, "batch"), redelivery, persistence);
    }

    /// Delivers each payload as it arrived.
    public QueuePolicy withoutBatching() {
        return new QueuePolicy(capacityBytes, consumers, overflow, null, redelivery, persistence);
    }

    public QueuePolicy withRedelivery(RedeliveryPolicy redelivery) {
        return new QueuePolicy(capacityBytes, consumers, overflow, batch,
                Objects.requireNonNull(redelivery, "redelivery"), persistence);
    }

    /// Attempts each request once.
    public QueuePolicy withoutRedelivery() {
        return new QueuePolicy(capacityBytes, consumers, overflow, batch, null, persistence);
    }

    /// Keeps the payloads on disk.
    public QueuePolicy withPersistence(PersistencePolicy persistence) {
        return new QueuePolicy(capacityBytes, consumers, overflow, batch, redelivery,
                Objects.requireNonNull(persistence, "persistence"));
    }
}
