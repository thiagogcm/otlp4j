package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.delivery.storage.PayloadSizer;
import dev.nthings.otlp4j.core.delivery.storage.QueueId;
import dev.nthings.otlp4j.core.delivery.storage.QueueStorage;
import dev.nthings.otlp4j.core.delivery.storage.StoredPayload;
import dev.nthings.otlp4j.core.delivery.storage.WeighedPayload;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Takes responsibility for payloads, and has a bounded set of workers deliver them. A payload is
/// acknowledged once it is in the queue. What becomes of it afterwards shows in the [FlushReport], the
/// log, and the metrics.
///
/// This class admits payloads and coordinates the workers. What waits, and in which batches, is the
/// [Backlog]'s; the [QueueStorage] holds it; [BatchDelivery] and [RequestDelivery] deliver it; and
/// [QueueLosses] accounts for what did not arrive.
///
/// ## Admission
///
/// Admission never waits for room. The capacity is in bytes and covers everything acknowledged and
/// unfinished, so it bounds the telemetry held during an outage. Each payload counts with its size and with
/// what [EntryLimits] states for tracking it. A payload that does not fit is handled
/// by the overflow policy. `FAIL` returns a retryable refusal and records nothing: the sender may retry,
/// and a successful retry must not later show up as a loss. `DROP_NEWEST` and `DROP_OLDEST` acknowledge
/// the payload and discard data, so those drops are losses of the queue.
///
/// A payload that goes to disk is written without the lock, so that no worker waits for the disk. Its room is
/// reserved meanwhile. Others are evicted for it only once it is written, so that a payload that cannot be
/// stored costs no other its place.
///
/// ## Redelivery
///
/// A request that failed retryably waits in the queue for its next attempt, not in a worker, so that a
/// destination that refuses one partition does not keep the workers from the others. The [Backlog] decides what
/// they may take meanwhile.
///
/// ## Flush
///
/// A flush closes the batches waiting at that moment, so that later payloads start new ones, and waits
/// for every payload up to the newest. It never waits for a payload admitted after the call, even when
/// workers finish out of order.
///
/// ## Shutdown
///
/// Without a durable storage, shutdown delivers what is queued, one attempt each, and loses what the time does
/// not suffice for. With one it only lets the attempts already running end, and leaves everything else to
/// the next start, whose redelivery budget starts afresh. A request that was delivered but not recorded as
/// finished when the process ended is delivered again.
final class DeliveryQueue<T extends SignalData> {

    private static final Logger log = LoggerFactory.getLogger(DeliveryQueue.class);
    private static final Duration FULL_QUEUE_RETRY_AFTER = Duration.ofMillis(100);
    private static final String EVICTED = "evicted from a full delivery queue by DROP_OLDEST";
    private static final String DISCARDED = "discarded because the delivery queue is full";
    private static final String LATE = "the delivery queue did not drain before its shutdown deadline";
    private static final String ABANDONED = "abandoned at shutdown: " + LATE;

    private final QueuePolicy policy;
    private final PayloadSplitter<T> splitter;
    private final PayloadSizer<T> sizer;
    private final QueueStorage<T> storage;
    private final QueueId id;
    private final QueueMetrics metrics;
    private final QueueLosses losses;
    private final BatchDelivery<T> delivery;
    private final StopSignal stop = new StopSignal();
    private final List<Thread> workers = new ArrayList<>();

    private final ReentrantLock lock = new ReentrantLock();
    /// A batch is ready, one started filling and needs a worker to time it, or admission closed.
    private final Condition work = lock.newCondition();
    /// A batch finished.
    private final Condition progress = lock.newCondition();
    /// Guarded by `lock`.
    private final Backlog<T> backlog;
    /// Guarded by `lock`.
    private boolean accepting = true;
    /// How many threads are removing payloads from the storage that no worker had. Guarded by `lock`.
    private int discarding;

    /// @param policy      the capacity, consumer count, overflow behaviour, batching and redelivery
    /// @param entries     what tracking a payload costs
    /// @param sizer       weighs payloads against the capacity and the batch sizes
    /// @param storage     holds the admitted payloads
    /// @param destination every admitted payload is delivered to it
    /// @param id          names the queue in the log
    /// @param metrics     counts every loss after admission and measures how long payloads wait
    DeliveryQueue(
            QueuePolicy policy,
            EntryLimits entries,
            PayloadSizer<T> sizer,
            QueueStorage<T> storage,
            SignalConsumer<T> destination,
            QueueId id,
            QueueMetrics metrics) {
        this.policy = policy;
        this.splitter = new PayloadSplitter<>(
                policy.batch() == null ? Long.MAX_VALUE : policy.batch().maxBytes(), sizer);
        this.sizer = sizer;
        this.storage = storage;
        this.id = id;
        this.metrics = metrics;
        this.losses = new QueueLosses(id, metrics);
        this.backlog = new Backlog<>(policy, entries);
        this.delivery = new BatchDelivery<>(
                new RequestDelivery<>(
                        destination, policy.redelivery(), id, losses, stop, storage.isDurable(), storage::isClosed),
                splitter, storage, losses, stop);
    }

    /// Queues what an earlier run left in the storage and starts the workers. Calling this more than once
    /// is an error.
    ///
    /// @throws UncheckedIOException when the storage cannot be opened
    synchronized void start() {
        if (!workers.isEmpty()) {
            throw new IllegalStateException("delivery queue already started");
        }
        recover();
        for (var i = 0; i < policy.consumers(); i++) {
            workers.add(Thread.ofVirtual().name("delivery-queue-" + id.exporter() + "-" + i)
                    .start(this::deliverBatches));
        }
    }

    /// Queues the recovered payloads whatever the capacity: it bounds what the queue accepts, and these
    /// were accepted.
    private void recover() {
        List<QueueStorage.Recovered<T>> recovered;
        try {
            recovered = storage.open();
        } catch (IOException unusable) {
            throw new UncheckedIOException("the storage of the delivery queue could not be opened", unusable);
        }
        if (recovered.isEmpty()) {
            return;
        }
        lock.lock();
        try {
            var now = System.nanoTime();
            for (var entry : recovered) {
                backlog.add(entry.payload(), partitionOf(entry.metadata()), List.of(), now);
            }
        } finally {
            lock.unlock();
        }
        var items = recovered.stream().mapToLong(entry -> entry.payload().items()).sum();
        log.info("exporter {} ({}) found {} items an earlier run left on disk and is delivering them",
                id.exporter(), id.signal(), items);
    }

    /// Offers a payload. A payload above the batch size cap is admitted as parts within it, all or none.
    /// One that cannot be weighed, or is larger than the whole capacity, is refused permanently whatever
    /// the overflow policy.
    ///
    /// @param context the request that brought the payload, of which the queue keeps the client's metadata and the
    ///                origins
    /// @return an acceptance when the payload is in the queue, as durably as its storage promises, or was
    ///         discarded by a drop policy; else a refusal
    DeliveryResult offer(ConsumeContext context, Payload<T> payload) {
        List<WeighedPayload<T>> parts;
        try {
            parts = splitter.split(sizer.weigh(payload));
        } catch (RuntimeException unusable) {
            return DeliveryResult.permanentFrom("failed to queue the payload", unusable);
        }
        var bytes = 0L;
        for (var part : parts) {
            bytes += part.bytes();
        }
        if (bytes == 0) {
            // Nothing to deliver, and it would occupy the queue without counting against its capacity.
            return DeliveryResult.accepted();
        }
        if (!backlog.canHold(bytes, parts.size())) {
            return DeliveryResult.tooLarge("a payload of " + bytes + " bytes, queued as " + parts.size()
                    + ", does not fit the delivery queue capacity of " + policy.capacityBytes() + " bytes");
        }
        var submission = new Submission<>(parts, bytes, partitionOf(context.metadata()), context.origins());
        return storage.isDurable() ? store(submission) : admit(submission, parts, false);
    }

    /// A payload on its way into the queue.
    ///
    /// @param parts     what it is admitted as, all or none
    /// @param bytes     what the parts weigh together
    /// @param partition the metadata they are delivered with
    /// @param origins   the spans they come from
    private record Submission<T extends SignalData>(
            List<WeighedPayload<T>> parts, long bytes, ClientMetadata partition, List<TraceContext> origins) {}

    /// Writes a payload to a durable storage and admits it. Its room is reserved while it is written.
    private DeliveryResult store(Submission<T> submission) {
        boolean reserved;
        lock.lock();
        try {
            if (!accepting) {
                return closed();
            }
            reserved = fits(submission);
            if (reserved) {
                backlog.reserve(submission.bytes(), submission.parts().size());
            }
        } finally {
            lock.unlock();
        }
        if (!reserved) {
            return overflow(submission);
        }
        @Nullable List<? extends StoredPayload<T>> stored = null;
        try {
            stored = storage.store(submission.parts(), submission.partition());
            var answer = admit(submission, stored, true);
            if (answer instanceof DeliveryResult.Accepted) {
                // A worker may already be delivering the payload: if this fails, its sender is told to retry
                // and the destination may see it twice.
                storage.commit(stored);
            }
            return answer;
        } catch (IOException unstorable) {
            return DeliveryResult.retryable(
                    "the delivery queue could not store the payload: " + unstorable, unstorable);
        } catch (RuntimeException unusable) {
            return DeliveryResult.permanentFrom("failed to store the payload", unusable);
        } finally {
            if (stored == null) {
                lock.lock();
                try {
                    release(submission);
                } finally {
                    lock.unlock();
                }
            }
        }
    }

    /// Admits a payload that the storage holds.
    ///
    /// @param reserved whether it was written with its room reserved
    private DeliveryResult admit(
            Submission<T> submission, List<? extends StoredPayload<T>> stored, boolean reserved) {
        boolean admitted;
        List<? extends StoredPayload<T>> evicted = List.of();
        // What was written and will not be delivered.
        List<? extends StoredPayload<T>> unwanted = List.of();
        lock.lock();
        try {
            if (reserved) {
                release(submission);
            }
            if (!accepting) {
                // What has been written waits for the next start, like everything else that is not delivered.
                return reserved ? DeliveryResult.accepted() : closed();
            }
            // With a reservation there is room, unless workers took what was to be evicted.
            admitted = fits(submission);
            if (admitted) {
                evicted = backlog.makeRoomFor(submission.bytes(), submission.parts().size());
                if (!evicted.isEmpty()) {
                    // Recorded before the barrier moves, so a flush the eviction completes reports it.
                    losses.dropped(BatchDelivery.items(evicted), EVICTED);
                    progress.signalAll();
                }
                enqueue(stored, submission.partition(), submission.origins());
            }
            if (reserved) {
                unwanted = admitted ? evicted : stored;
            }
            if (!unwanted.isEmpty()) {
                discarding++;
            }
        } finally {
            lock.unlock();
        }
        if (!unwanted.isEmpty()) {
            discard(unwanted);
        }
        if (!admitted) {
            return overflow(submission);
        }
        if (!evicted.isEmpty()) {
            losses.tell(BatchDelivery.items(evicted), EVICTED);
        }
        return DeliveryResult.accepted();
    }

    /// Whether there is room for a payload, or can be made. Called with the lock held.
    private boolean fits(Submission<T> submission) {
        var bytes = submission.bytes();
        var payloads = submission.parts().size();
        return policy.overflow() == OverflowPolicy.DROP_OLDEST
                ? backlog.canMakeRoomFor(bytes, payloads)
                : backlog.hasRoomFor(bytes, payloads);
    }

    /// Gives up the room of a payload that is no longer being written. Called with the lock held.
    private void release(Submission<T> submission) {
        backlog.release(submission.bytes(), submission.parts().size());
        if (!accepting) {
            progress.signalAll();
        }
    }

    private static DeliveryResult closed() {
        return DeliveryResult.shuttingDown("delivery queue is shutting down");
    }

    /// Does what the policy says about a payload there is no room for.
    private DeliveryResult overflow(Submission<T> submission) {
        if (policy.overflow() == OverflowPolicy.FAIL) {
            return DeliveryResult.throttled(FULL_QUEUE_RETRY_AFTER, "delivery queue full");
        }
        var items = BatchDelivery.items(submission.parts());
        losses.dropped(items, DISCARDED);
        losses.tell(items, DISCARDED);
        return DeliveryResult.accepted();
    }

    /// Removes payloads from a durable storage that are no longer in the queue and were not delivered. It has been
    /// counted in `discarding`, for a shutdown to wait until they cannot come back with the next start.
    private void discard(List<? extends StoredPayload<T>> payloads) {
        try {
            storage.remove(payloads);
        } finally {
            lock.lock();
            try {
                discarding--;
                progress.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }

    /// Called with the lock held.
    private void enqueue(
            List<? extends StoredPayload<T>> parts, ClientMetadata partition, List<TraceContext> origins) {
        var now = System.nanoTime();
        for (var part : parts) {
            if (backlog.add(part, partition, origins, now)) {
                work.signal();
            }
        }
    }

    /// The metadata every payload of a batch shares, which is both what keeps batches apart and what a
    /// batch is delivered with: the configured headers and nothing else. The other headers
    /// describe one sender, and attributing them to the whole batch would route one client's telemetry as
    /// another's. A header the client did not send stays absent, which differs from one it
    /// sent without values. Without batching a payload keeps its own metadata.
    private ClientMetadata partitionOf(ClientMetadata metadata) {
        var batching = policy.batch();
        if (batching == null) {
            return metadata;
        }
        if (batching.metadataKeys().isEmpty() || metadata.headers().isEmpty()) {
            return ClientMetadata.empty();
        }
        var shared = new HashMap<String, List<String>>();
        for (var name : batching.metadataKeys()) {
            var values = metadata.headers().get(name);
            if (values != null) {
                shared.put(name, values);
            }
        }
        return shared.isEmpty() ? ClientMetadata.empty() : new ClientMetadata(shared);
    }

    private void deliverBatches() {
        try {
            var more = true;
            while (more) {
                try {
                    more = deliverNext();
                } catch (Error failure) {
                    // No memory was left even to arrange another attempt, for example. A queue without workers
                    // would go on accepting payloads that nobody delivers.
                    losses.interrupted(failure);
                    log.error("a worker of exporter {} ({}) ran into an error and goes on with the next batch",
                            id.exporter(), id.signal(), failure);
                }
            }
        } catch (InterruptedException e) {
            // Only a stop that ran out of time interrupts a worker, which may have postponed a batch since.
            Thread.currentThread().interrupt();
            if (storage.isDurable()) {
                finish(takeWaiting());
            } else {
                abandonWaiting(e, ABANDONED);
            }
        }
    }

    /// @return false once admission has closed and nothing is left to deliver
    private boolean deliverNext() throws InterruptedException {
        var batch = take();
        if (batch == null) {
            return false;
        }
        @Nullable Batch<T> remaining = null;
        try {
            if (batch.redelivery() == null) {
                metrics.waited(System.nanoTime() - batch.openedAt());
            }
            remaining = delivery.deliver(batch);
        } finally {
            // Last, so that a flush this completes sees every loss.
            settle(batch, remaining);
        }
        return true;
    }

    /// @param remaining what is to be delivered again, or null when the queue is finished with the batch
    private void settle(Batch<T> batch, @Nullable Batch<T> remaining) {
        if (remaining == null) {
            finish(List.of(batch));
            return;
        }
        lock.lock();
        try {
            backlog.postpone(batch, remaining);
        } finally {
            lock.unlock();
        }
    }

    /// Waits for a batch to deliver, or returns null once admission has closed and none is left. An idle
    /// worker sleeps until it is signalled, except that while batches are filling or postponed at least one
    /// sleeps no longer than until the next one is ready.
    private @Nullable Batch<T> take() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (true) {
                var now = System.nanoTime();
                var batch = backlog.take(now);
                if (batch != null) {
                    if (backlog.hasWaiting()) {
                        // This worker is leaving, so another must take the next batch or time it.
                        work.signal();
                    }
                    return batch;
                }
                if (!accepting) {
                    return null;
                }
                var fill = backlog.nanosUntilReady(now);
                if (fill.isPresent()) {
                    work.awaitNanos(fill.getAsLong());
                } else {
                    work.await();
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private void finish(List<Batch<T>> batches) {
        lock.lock();
        try {
            batches.forEach(backlog::finish);
            progress.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private void abandonWaiting(Throwable cause, String reason) {
        abandon(takeWaiting(), cause, reason);
    }

    private void abandon(List<Batch<T>> abandoned, Throwable cause, String reason) {
        losses.failed(abandoned.stream().map(Batch::items).toList(), cause, reason);
        finish(abandoned);
    }

    private List<Batch<T>> takeWaiting() {
        lock.lock();
        try {
            return backlog.takeAll();
        } finally {
            lock.unlock();
        }
    }

    /// Delivers what waits without further batching, waits for every payload admitted before this call,
    /// then reports every loss not yet reported.
    ///
    /// @throws TimeoutException when the budget ran out first; the losses stay for the next flush
    FlushReport flush(TimeBudget budget) throws InterruptedException, TimeoutException {
        if (!awaitDelivery(budget)) {
            throw new TimeoutException("the delivery queue did not drain in time");
        }
        return losses.take();
    }

    /// Waits until every payload admitted before this call is finished.
    ///
    /// @return false when the budget ran out first
    private boolean awaitDelivery(TimeBudget budget) throws InterruptedException {
        lock.lock();
        try {
            backlog.closeAll();
            work.signalAll();
            var barrier = backlog.lastSequence();
            while (!backlog.isFinishedThrough(barrier)) {
                if (budget.isSpent()) {
                    return false;
                }
                progress.awaitNanos(budget.remainingNanos());
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /// Waits until no sender uses the storage any more, once admission has closed.
    ///
    /// @return false when the budget ran out first
    private boolean awaitSenders(TimeBudget budget) throws InterruptedException {
        lock.lock();
        try {
            while (backlog.hasReservations() || discarding > 0) {
                if (budget.isSpent()) {
                    return false;
                }
                progress.awaitNanos(budget.remainingNanos());
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /// Stops admission, drains the queue as far as its storage calls for, and ends the workers.
    ///
    /// @throws TimeoutException when the budget ran out first; the batches still waiting for a worker are
    ///                          then lost and reported as such. Durable storage never makes this happen.
    FlushReport drainAndStop(TimeBudget budget) throws InterruptedException, TimeoutException {
        stopAccepting();
        if (storage.isDurable()) {
            return stopAndKeep(budget);
        }
        try {
            return flush(budget);
        } catch (InterruptedException | TimeoutException unfinished) {
            abandonWaiting(new IllegalStateException(LATE, unfinished), ABANDONED);
            workers.forEach(Thread::interrupt);
            throw unfinished;
        }
    }

    private FlushReport stopAndKeep(TimeBudget budget) throws InterruptedException {
        finish(takeWaiting());
        var ended = false;
        try {
            ended = awaitDelivery(budget) && awaitSenders(budget);
        } finally {
            // Before the workers are interrupted, so that an attempt the interruption ends is not recorded.
            var kept = storage.close();
            if (!ended) {
                workers.forEach(Thread::interrupt);
            }
            if (kept > 0) {
                log.info("exporter {} ({}) stopped with {} items undelivered, which stay on disk for its next start",
                        id.exporter(), id.signal(), kept);
            }
        }
        return losses.take();
    }

    /// Closes admission, wakes every idle worker so that each exits once nothing is left for it, and ends
    /// every redelivery wait.
    private void stopAccepting() {
        lock.lock();
        try {
            // First, so that a request whose wait this ends gets one attempt, not several.
            stop.raise();
            accepting = false;
            backlog.stop();
            work.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /// The bytes acknowledged and not yet finished with: waiting for a worker, being delivered, or waiting
    /// out a backoff. This is the size to watch for an outage.
    long heldBytes() {
        return backlog.heldBytes();
    }
}
