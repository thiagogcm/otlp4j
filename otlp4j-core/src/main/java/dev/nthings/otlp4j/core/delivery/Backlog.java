package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.delivery.storage.StoredPayload;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.model.SignalData;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;

/// Everything a [DeliveryQueue] has acknowledged and not finished with, grouped into batches.
///
/// A batch is waiting until a worker takes it, and unfinished until its delivery is settled. A waiting
/// batch is first filling, then ready: it becomes ready at the policy's minimum size, when its flush
/// timeout elapses, or when it is closed. A ready batch that is not closed goes on accepting payloads
/// of its partition until a worker takes it or the next payload would not fit. Without a batch policy
/// every payload is a closed batch of its own.
///
/// Payloads are numbered in the order they arrive, and a batch goes by the number of its oldest one. That
/// orders evictions, which must take the oldest payloads whatever batches they are in, and lets a flush
/// wait for everything up to a number.
///
/// Admission does not slow down as the backlog grows: the only cost above constant time is one ordered
/// map entry per batch. Not thread-safe: the queue guards it with its lock. Times are [System#nanoTime]
/// values the caller supplies.
final class Backlog<T extends SignalData> {

    private final long capacityBytes;
    private final @Nullable BatchPolicy policy;
    private final long flushTimeoutNanos;

    /// The one batch per partition that still accepts payloads.
    private final Map<ClientMetadata, Batch<T>> open = new HashMap<>();
    /// Waiting batches below the minimum size, oldest first, which is also the order they time out in.
    private final LinkedHashSet<Batch<T>> filling = new LinkedHashSet<>();
    /// Waiting batches a worker may take, in the order they became ready.
    private final LinkedHashSet<Batch<T>> ready = new LinkedHashSet<>();
    /// The batches of `filling` and `ready` by sequence.
    private final TreeMap<Long, Batch<T>> waiting = new TreeMap<>();
    /// The sequences of batches taken and not finished.
    private final TreeSet<Long> taken = new TreeSet<>();
    private long lastSequence;
    private long heldBytes;
    private long waitingBytes;

    Backlog(QueuePolicy policy) {
        this.capacityBytes = policy.capacityBytes();
        this.policy = policy.batch();
        this.flushTimeoutNanos =
                this.policy == null ? 0 : TimeUnit.NANOSECONDS.convert(this.policy.flushTimeout());
    }

    /// The bytes of every unfinished batch.
    long heldBytes() {
        return heldBytes;
    }

    boolean hasRoomFor(long bytes) {
        return bytes <= capacityBytes - heldBytes;
    }

    /// Whether `bytes` fit once enough waiting payloads are evicted. They may not, because of the batches
    /// being delivered.
    boolean canMakeRoomFor(long bytes) {
        return bytes <= capacityBytes - (heldBytes - waitingBytes);
    }

    /// Evicts the oldest waiting payloads until `bytes` fit, or nothing when evicting them all would not
    /// make enough room.
    ///
    /// @return the evicted payloads, empty when none had to be or there is no room to be made
    List<StoredPayload<T>> makeRoomFor(long bytes) {
        var evicted = new ArrayList<StoredPayload<T>>();
        if (!canMakeRoomFor(bytes)) {
            return evicted;
        }
        while (!hasRoomFor(bytes)) {
            var batch = waiting.pollFirstEntry().getValue();
            var part = batch.removeOldest();
            evicted.add(part);
            waitingBytes -= part.bytes();
            heldBytes -= part.bytes();
            if (batch.isEmpty()) {
                open.remove(batch.metadata(), batch);
                filling.remove(batch);
                ready.remove(batch);
            } else {
                waiting.put(batch.sequence(), batch);
            }
        }
        return evicted;
    }

    /// Adds a payload that has been found to fit.
    ///
    /// @param origins the spans it comes from
    /// @return whether an idle worker has something new to do: a batch became ready, or one started
    ///     filling with no other filling batch for a worker to be timing already
    boolean add(StoredPayload<T> part, ClientMetadata metadata, List<TraceContext> origins, long now) {
        heldBytes += part.bytes();
        waitingBytes += part.bytes();
        var arrival = new Batch.Arrival<>(++lastSequence, part, origins);
        if (policy == null) {
            ready.add(newBatch(arrival, metadata, now));
            return true;
        }
        var readied = false;
        var batch = open.get(metadata);
        if (batch != null && batch.bytes() + part.bytes() > policy.maxBytes()) {
            readied = markReady(batch);
            open.remove(metadata);
            batch = null;
        }
        var untimed = false;
        if (batch == null) {
            untimed = filling.isEmpty();
            batch = newBatch(arrival, metadata, now);
            open.put(metadata, batch);
            filling.add(batch);
        } else {
            batch.add(arrival);
        }
        if (batch.bytes() >= policy.minBytes()) {
            readied |= markReady(batch);
        }
        return readied || untimed;
    }

    private Batch<T> newBatch(Batch.Arrival<T> first, ClientMetadata metadata, long now) {
        var batch = new Batch<T>(metadata, now);
        batch.add(first);
        waiting.put(batch.sequence(), batch);
        return batch;
    }

    private boolean markReady(Batch<T> batch) {
        return filling.remove(batch) && ready.add(batch);
    }

    /// Takes the batch that has been ready longest. It stays unfinished until [#finish].
    @Nullable Batch<T> take(long now) {
        while (!filling.isEmpty() && remainingFill(filling.getFirst(), now) <= 0) {
            markReady(filling.getFirst());
        }
        if (ready.isEmpty()) {
            return null;
        }
        var batch = ready.removeFirst();
        open.remove(batch.metadata(), batch);
        waiting.remove(batch.sequence());
        taken.add(batch.sequence());
        waitingBytes -= batch.bytes();
        return batch;
    }

    /// How long until the oldest filling batch times out, or empty when none is filling.
    OptionalLong nanosUntilReady(long now) {
        return filling.isEmpty()
                ? OptionalLong.empty()
                : OptionalLong.of(remainingFill(filling.getFirst(), now));
    }

    private long remainingFill(Batch<T> batch, long now) {
        return flushTimeoutNanos - (now - batch.openedAt());
    }

    /// Whether any batch is waiting for a worker or for its flush timeout.
    boolean hasWaiting() {
        return !waiting.isEmpty();
    }

    /// Makes every waiting batch ready and closes it, so a later payload starts a new batch.
    void closeAll() {
        open.clear();
        ready.addAll(filling);
        filling.clear();
    }

    /// Takes every waiting batch, for a queue that will not deliver them.
    List<Batch<T>> takeAll() {
        closeAll();
        var batches = List.copyOf(ready);
        ready.clear();
        taken.addAll(waiting.keySet());
        waiting.clear();
        waitingBytes = 0;
        return batches;
    }

    /// Releases the capacity of a taken batch whose outcome has been recorded.
    void finish(Batch<T> batch) {
        heldBytes -= batch.bytes();
        taken.remove(batch.sequence());
    }

    /// The number of the newest payload, for [#isFinishedThrough].
    long lastSequence() {
        return lastSequence;
    }

    /// Whether every batch whose oldest payload is numbered up to `sequence` is finished. Once
    /// [#closeAll] has run, no batch holds payloads from both sides of [#lastSequence].
    boolean isFinishedThrough(long sequence) {
        return (waiting.isEmpty() || waiting.firstKey() > sequence) && (taken.isEmpty() || taken.first() > sequence);
    }
}
