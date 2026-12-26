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
import java.util.Objects;
import java.util.OptionalLong;
import java.util.PriorityQueue;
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
/// every payload is a closed batch of its own, and all are of one partition.
///
/// A batch whose delivery failed is [postponed][#postpone]: it becomes ready again when it is due. Until it is
/// finished it counts as one of the deliveries that the consumer count limits. When they are that many, the
/// other batches of its partition are held back, and those of the partitions without a failure are not. A
/// destination that is down thus gets no more requests than there are consumers, plus one for each partition,
/// and one that refuses a single partition gets the telemetry of the others.
///
/// Payloads are numbered in the order they arrive, and a batch goes by the number of its oldest one. That
/// orders evictions, which must take the oldest payloads whatever batches they are in, and lets a flush
/// wait for everything up to a number.
///
/// Admission does not slow down as the backlog grows: the only cost above constant time is one ordered
/// map entry per batch. Not thread-safe: the queue guards it with its lock. Times are [System#nanoTime]
/// values the caller supplies.
final class Backlog<T extends SignalData> {

    /// A partition with failed deliveries that are not finished.
    private static final class Failing<T extends SignalData> {

        /// How many batches failed and are not finished.
        private int batches;
        /// The ready batches held back, in the order they became ready.
        private final LinkedHashSet<Batch<T>> heldBack = new LinkedHashSet<>();
    }

    private final long capacityBytes;
    private final EntryLimits entries;
    private final int consumers;
    private final @Nullable BatchPolicy policy;
    private final long flushTimeoutNanos;

    /// The one batch per partition that still accepts payloads.
    private final Map<ClientMetadata, Batch<T>> open = new HashMap<>();
    /// Waiting batches below the minimum size, oldest first, which is also the order they time out in.
    private final LinkedHashSet<Batch<T>> filling = new LinkedHashSet<>();
    /// The batches a worker may take, in the order they became ready: waiting ones, unless their partition holds
    /// them back, and postponed ones that are due.
    private final LinkedHashSet<Batch<T>> ready = new LinkedHashSet<>();
    /// The batches that wait for their first delivery, by sequence.
    private final TreeMap<Long, Batch<T>> waiting = new TreeMap<>();
    /// The batches that are to be delivered again and not due yet, the next one first.
    private final PriorityQueue<Batch<T>> postponed =
            new PriorityQueue<>((one, other) -> Long.signum(dueAt(one) - dueAt(other)));
    private final Map<ClientMetadata, Failing<T>> failing = new HashMap<>();
    /// The sequences of the batches taken and not finished, postponed ones included.
    private final TreeSet<Long> taken = new TreeSet<>();
    private boolean stopping;
    private long lastSequence;
    /// Changed under the lock of the queue like everything else, and read by its gauge without.
    private volatile long heldBytes;
    private long waitingBytes;
    private long heldPayloads;
    private long waitingPayloads;
    /// What the payloads that are being written to the storage will count.
    private long reservedBytes;
    private long reservedPayloads;

    Backlog(QueuePolicy policy, EntryLimits entries) {
        this.capacityBytes = policy.capacityBytes();
        this.entries = entries;
        this.consumers = policy.consumers();
        this.policy = policy.batch();
        this.flushTimeoutNanos =
                this.policy == null ? 0 : TimeUnit.NANOSECONDS.convert(this.policy.flushTimeout());
    }

    /// What every unfinished batch counts against the capacity. Unlike the rest of this class it may be read without
    /// the lock.
    long heldBytes() {
        return heldBytes;
    }

    /// Whether `payloads` payloads that weigh `bytes` together fit into an empty backlog.
    boolean canHold(long bytes, int payloads) {
        return entries.charge(bytes, payloads) <= capacityBytes && payloads <= entries.most();
    }

    boolean hasRoomFor(long bytes, int payloads) {
        return entries.charge(bytes, payloads) <= capacityBytes - heldBytes - reservedBytes
                && payloads <= entries.most() - heldPayloads - reservedPayloads;
    }

    /// Whether `payloads` payloads that weigh `bytes` together fit once enough waiting ones are evicted. They may
    /// not, because of the batches being delivered.
    boolean canMakeRoomFor(long bytes, int payloads) {
        return entries.charge(bytes, payloads) <= capacityBytes - (heldBytes - waitingBytes) - reservedBytes
                && payloads <= entries.most() - (heldPayloads - waitingPayloads) - reservedPayloads;
    }

    /// Keeps the room that was found for `payloads` payloads until they are stored. Nothing is evicted for them yet,
    /// because storing them may fail.
    void reserve(long bytes, int payloads) {
        reservedBytes += entries.charge(bytes, payloads);
        reservedPayloads += payloads;
    }

    /// Gives up what [#reserve] kept.
    void release(long bytes, int payloads) {
        reservedBytes -= entries.charge(bytes, payloads);
        reservedPayloads -= payloads;
    }

    boolean hasReservations() {
        return reservedPayloads > 0;
    }

    /// Evicts the oldest waiting payloads until `payloads` payloads that weigh `bytes` together fit, or nothing when
    /// evicting them all would not make enough room. Those that are being stored evict others themselves once they are.
    ///
    /// @return the evicted payloads, empty when none had to be or there is no room to be made
    List<StoredPayload<T>> makeRoomFor(long bytes, int payloads) {
        var evicted = new ArrayList<StoredPayload<T>>();
        if (!canMakeRoomFor(bytes, payloads)) {
            return evicted;
        }
        var charge = entries.charge(bytes, payloads);
        while (charge > capacityBytes - heldBytes || payloads > entries.most() - heldPayloads) {
            var batch = waiting.pollFirstEntry().getValue();
            var part = batch.removeOldest();
            evicted.add(part);
            hold(-part.bytes(), -1);
            waits(-part.bytes(), -1);
            if (batch.isEmpty()) {
                open.remove(batch.metadata(), batch);
                filling.remove(batch);
                ready.remove(batch);
                var partition = failing.get(partitionOf(batch));
                if (partition != null) {
                    partition.heldBack.remove(batch);
                }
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
        hold(part.bytes(), 1);
        waits(part.bytes(), 1);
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
        var batch = new Batch<T>(metadata, now, policy == null ? 1 : 4);
        batch.add(first);
        waiting.put(batch.sequence(), batch);
        return batch;
    }

    private boolean markReady(Batch<T> batch) {
        return filling.remove(batch) && ready.add(batch);
    }

    /// Takes the batch that has been ready longest and is not held back. It stays unfinished until [#finish].
    @Nullable Batch<T> take(long now) {
        while (!filling.isEmpty() && remainingFill(filling.getFirst(), now) <= 0) {
            markReady(filling.getFirst());
        }
        while (!postponed.isEmpty() && dueAt(postponed.element()) - now <= 0) {
            ready.add(postponed.remove());
        }
        var batch = nextReady();
        if (batch != null && batch.redelivery() == null) {
            open.remove(batch.metadata(), batch);
            waiting.remove(batch.sequence());
            taken.add(batch.sequence());
            waits(-batch.bytes(), -batch.size());
        }
        return batch;
    }

    private @Nullable Batch<T> nextReady() {
        var holdsBack = taken.size() >= consumers && !stopping;
        while (!ready.isEmpty()) {
            var batch = ready.removeFirst();
            var partition = failing.get(partitionOf(batch));
            if (!holdsBack || partition == null || batch.redelivery() != null) {
                return batch;
            }
            partition.heldBack.add(batch);
        }
        if (!holdsBack) {
            for (var partition : failing.values()) {
                if (!partition.heldBack.isEmpty()) {
                    return partition.heldBack.removeFirst();
                }
            }
        }
        return null;
    }

    /// What a failed delivery holds back. Without a batch policy the metadata is all that a client sent, which
    /// may differ in every request, so it does not tell partitions apart.
    private ClientMetadata partitionOf(Batch<T> batch) {
        return policy == null ? ClientMetadata.empty() : batch.metadata();
    }

    /// How long until the oldest filling batch times out or a postponed one is due, or empty when there is
    /// neither.
    OptionalLong nanosUntilReady(long now) {
        if (filling.isEmpty() && postponed.isEmpty()) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(Math.min(
                filling.isEmpty() ? Long.MAX_VALUE : remainingFill(filling.getFirst(), now),
                postponed.isEmpty() ? Long.MAX_VALUE : dueAt(postponed.element()) - now));
    }

    private long remainingFill(Batch<T> batch, long now) {
        return flushTimeoutNanos - (now - batch.openedAt());
    }

    private static long dueAt(Batch<?> postponed) {
        return Objects.requireNonNull(postponed.redelivery()).dueAt();
    }

    /// Whether a worker has a batch to take or to time.
    boolean hasWaiting() {
        return !waiting.isEmpty() || !postponed.isEmpty() || !ready.isEmpty();
    }

    /// Takes back what is left of a taken batch, until it is due.
    void postpone(Batch<T> batch, Batch<T> remaining) {
        release(batch);
        hold(remaining.bytes(), remaining.size());
        taken.add(remaining.sequence());
        if (batch.redelivery() == null) {
            failing.computeIfAbsent(partitionOf(batch), _ -> new Failing<>()).batches++;
        }
        if (stopping) {
            ready.add(remaining);
        } else {
            postponed.add(remaining);
        }
    }

    /// Lets every batch be taken at once, whatever failed and whenever it is due.
    void stop() {
        stopping = true;
        closeAll();
        ready.addAll(postponed);
        postponed.clear();
    }

    /// Makes every waiting batch ready and closes it, so a later payload starts a new batch.
    void closeAll() {
        open.clear();
        ready.addAll(filling);
        filling.clear();
    }

    /// Takes every batch that no worker has, for a queue that will not deliver them.
    List<Batch<T>> takeAll() {
        closeAll();
        ready.addAll(postponed);
        postponed.clear();
        for (var partition : failing.values()) {
            ready.addAll(partition.heldBack);
            partition.heldBack.clear();
        }
        var batches = List.copyOf(ready);
        ready.clear();
        taken.addAll(waiting.keySet());
        waiting.clear();
        waitingBytes = 0;
        waitingPayloads = 0;
        return batches;
    }

    /// Releases the capacity of a taken batch whose outcome has been recorded.
    void finish(Batch<T> batch) {
        release(batch);
        if (batch.redelivery() == null) {
            return;
        }
        var partition = failing.get(partitionOf(batch));
        if (--partition.batches == 0) {
            failing.remove(partitionOf(batch));
            // They have been ready longer than any other.
            partition.heldBack.reversed().forEach(ready::addFirst);
        }
    }

    private void release(Batch<T> batch) {
        hold(-batch.bytes(), -batch.size());
        taken.remove(batch.sequence());
    }

    private void hold(long bytes, int payloads) {
        heldBytes += entries.charge(bytes, payloads);
        heldPayloads += payloads;
    }

    private void waits(long bytes, int payloads) {
        waitingBytes += entries.charge(bytes, payloads);
        waitingPayloads += payloads;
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
