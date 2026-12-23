package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.delivery.storage.QueueStorage;
import dev.nthings.otlp4j.core.delivery.storage.StoredPayload;
import dev.nthings.otlp4j.core.delivery.storage.WeighedPayload;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadSizer;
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
/// unfinished, so it bounds the telemetry held during an outage. A payload that does not fit is handled
/// by the overflow policy. `FAIL` returns a retryable refusal and records nothing: the sender may retry,
/// and a successful retry must not later show up as a loss. `DROP_NEWEST` and `DROP_OLDEST` acknowledge
/// the payload and discard data, so those drops are losses of the queue.
///
/// ## Flush
///
/// A flush closes the batches waiting at that moment, so that later payloads start new ones, and waits
/// for every payload up to the newest. It never waits for a payload admitted after the call, even when
/// workers finish out of order.
///
/// ## Shutdown
///
/// Without a durable storage, shutdown delivers what waits, one attempt each, and loses what the time does
/// not suffice for. With one it only lets the attempts already running end, and leaves everything else to
/// the next start, whose redelivery budget starts afresh. A request that was delivered but not recorded as
/// finished when the process ended is delivered again.
final class DeliveryQueue<T> {

    private static final Logger log = LoggerFactory.getLogger(DeliveryQueue.class);
    private static final Duration FULL_QUEUE_RETRY_AFTER = Duration.ofMillis(100);
    private static final String EVICTED = "evicted from a full delivery queue by DROP_OLDEST";
    private static final String DISCARDED = "discarded because the delivery queue is full";

    private final DeliveryQueuePolicy policy;
    private final PayloadSplitter splitter;
    private final PayloadSizer sizer;
    private final QueueStorage<T> storage;
    private final Provenance provenance;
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

    /// @param policy      the capacity, consumer count, overflow behaviour and batching
    /// @param redelivery  the redelivery schedule and budget, or null to attempt each request once
    /// @param sizer       weighs payloads against the capacity and the batch sizes
    /// @param storage     holds the admitted payloads
    /// @param destination every admitted payload is delivered to it
    /// @param provenance  the component identity attached to results
    /// @param metrics     counts every loss after admission and measures how long payloads wait
    DeliveryQueue(
            DeliveryQueuePolicy policy,
            @Nullable RedeliveryPolicy redelivery,
            PayloadSizer sizer,
            QueueStorage<T> storage,
            SignalConsumer<T> destination,
            Provenance provenance,
            QueueMetrics metrics) {
        this.policy = policy;
        this.splitter = new PayloadSplitter(policy.batch() == null ? Long.MAX_VALUE : policy.batch().maxBytes(), sizer);
        this.sizer = sizer;
        this.storage = storage;
        this.provenance = provenance;
        this.metrics = metrics;
        this.losses = new QueueLosses(provenance, metrics);
        this.backlog = new Backlog<>(policy);
        this.delivery = new BatchDelivery<>(
                new RequestDelivery<>(
                        destination, redelivery, provenance, losses, stop, storage.isDurable(), storage::isClosed),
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
        for (var i = 0; i < policy.numConsumers(); i++) {
            workers.add(Thread.ofVirtual().name("delivery-queue-" + provenance.componentId() + "-" + i)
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
                provenance.componentId(), provenance.signal(), items);
    }

    // --- admission ---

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
            parts = splitter.split(WeighedPayload.of(payload, sizer));
        } catch (RuntimeException unusable) {
            return DeliveryResult.permanentFrom("failed to queue the payload", unusable, provenance);
        }
        var bytes = parts.stream().mapToLong(WeighedPayload::bytes).sum();
        if (bytes == 0) {
            // Nothing to deliver, and it would occupy the queue without counting against its capacity.
            return DeliveryResult.accepted(provenance);
        }
        if (bytes > policy.capacityBytes()) {
            return DeliveryResult.permanent("a payload of " + bytes + " bytes exceeds the delivery queue capacity of "
                    + policy.capacityBytes() + " bytes", provenance);
        }
        var partition = partitionOf(context.metadata());
        QueueStorage.Prepared<T> prepared;
        try {
            prepared = storage.prepare(parts, partition);
        } catch (RuntimeException unusable) {
            return DeliveryResult.permanentFrom("failed to store the payload", unusable, provenance);
        }
        try {
            return admit(prepared, partition, context.origins(), parts, bytes);
        } catch (IOException unstorable) {
            return DeliveryResult.retryable(
                    "the delivery queue could not store the payload: " + unstorable, unstorable, provenance);
        }
    }

    private DeliveryResult admit(
            QueueStorage.Prepared<T> prepared, ClientMetadata partition, List<TraceContext> origins,
            List<WeighedPayload<T>> parts, long bytes) throws IOException {
        @Nullable List<? extends StoredPayload<T>> stored = null;
        var evictedItems = 0L;
        lock.lock();
        try {
            if (!accepting) {
                return DeliveryResult.shuttingDown("delivery queue is shutting down", provenance);
            }
            var fits = policy.overflow() == OverflowPolicy.DROP_OLDEST
                    ? backlog.canMakeRoomFor(bytes)
                    : backlog.hasRoomFor(bytes);
            if (fits) {
                // Before the eviction, so that a payload that cannot be stored costs no other its place.
                stored = prepared.store();
                evictedItems = evictFor(bytes);
                enqueue(stored, partition, origins);
            } else if (policy.overflow() == OverflowPolicy.FAIL) {
                return DeliveryResult.throttled(FULL_QUEUE_RETRY_AFTER, "delivery queue full", provenance);
            } else {
                losses.dropped(BatchDelivery.items(parts), DISCARDED);
            }
        } finally {
            lock.unlock();
        }
        if (evictedItems > 0) {
            losses.tell(evictedItems, EVICTED);
        }
        if (stored == null) {
            losses.tell(BatchDelivery.items(parts), DISCARDED);
        } else {
            // Outside the lock, so that waiting for the device holds up neither the workers nor the senders
            // that will share the next wait. A worker may already be delivering the payload: if this fails,
            // its sender is told to retry and the destination may see it twice.
            storage.commit(stored);
        }
        return DeliveryResult.accepted(provenance);
    }

    /// Makes room by dropping the oldest waiting payloads. Called with the lock held.
    ///
    /// @return the items dropped
    private long evictFor(long bytes) {
        var evicted = backlog.makeRoomFor(bytes);
        if (evicted.isEmpty()) {
            return 0;
        }
        var items = BatchDelivery.items(evicted);
        // Recorded before the barrier moves, so a flush the eviction completes reports it.
        losses.dropped(items, EVICTED);
        storage.remove(evicted);
        progress.signalAll();
        return items;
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
        if (batching.metadataKeys().isEmpty()) {
            return ClientMetadata.empty();
        }
        var shared = new HashMap<>(metadata.headers());
        shared.keySet().retainAll(batching.metadataKeys());
        return new ClientMetadata(shared);
    }

    // --- workers ---

    private void deliverBatches() {
        try {
            for (var batch = take(); batch != null; batch = take()) {
                metrics.waited(System.nanoTime() - batch.openedAt());
                try {
                    delivery.deliver(batch);
                } catch (Error fatal) {
                    closeAfter(fatal);
                    throw fatal;
                } finally {
                    // Last, so that a flush this completes sees every loss.
                    finish(List.of(batch));
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /// Waits for a batch to deliver, or returns null once admission has closed and none is left. An idle
    /// worker sleeps until it is signalled, except that while batches are filling at least one sleeps no
    /// longer than the oldest one's flush timeout.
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

    /// Closes the queue after a fatal error killed a worker: callers cannot queue work that may have no
    /// consumer left. What waits is lost to the same failure, or left to the next start when the storage is
    /// durable.
    private void closeAfter(Error fatal) {
        stopAccepting();
        var reason = "delivery worker died of a fatal error: " + fatal;
        if (storage.isDurable()) {
            // A flush must not report that everything was delivered.
            losses.interrupted(fatal);
            log.error("the queue of exporter {} ({}) stopped and keeps its payloads for the next start: {}",
                    provenance.componentId(), provenance.signal(), reason);
            finish(takeWaiting());
        } else {
            abandonWaiting(fatal, reason);
        }
    }

    private void abandonWaiting(Throwable cause, String reason) {
        var abandoned = takeWaiting();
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

    // --- flush and shutdown ---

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
            workers.forEach(Thread::interrupt);
            var late = "the delivery queue did not drain before its shutdown deadline";
            abandonWaiting(new IllegalStateException(late, unfinished), "abandoned at shutdown: " + late);
            throw unfinished;
        }
    }

    private FlushReport stopAndKeep(TimeBudget budget) throws InterruptedException {
        finish(takeWaiting());
        var ended = false;
        try {
            ended = awaitDelivery(budget);
        } finally {
            // Before the workers are interrupted, so that an attempt the interruption ends is not recorded.
            var kept = storage.close();
            if (!ended) {
                workers.forEach(Thread::interrupt);
            }
            if (kept > 0) {
                log.info("exporter {} ({}) stopped with {} items undelivered, which stay on disk for its next start",
                        provenance.componentId(), provenance.signal(), kept);
            }
        }
        return losses.take();
    }

    /// Closes admission, wakes every idle worker so that each exits once nothing is left for it, and ends
    /// every redelivery wait.
    private void stopAccepting() {
        lock.lock();
        try {
            accepting = false;
            backlog.closeAll();
            work.signalAll();
        } finally {
            lock.unlock();
        }
        stop.raise();
    }

    /// The bytes acknowledged and not yet finished with: waiting for a worker, being delivered, or waiting
    /// out a backoff. This is the size to watch for an outage.
    long heldBytes() {
        lock.lock();
        try {
            return backlog.heldBytes();
        } finally {
            lock.unlock();
        }
    }
}
