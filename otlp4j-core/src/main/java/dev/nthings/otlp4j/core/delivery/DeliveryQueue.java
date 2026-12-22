package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.LossLedger;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadSizer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

/// A bounded delivery boundary that merges what waits in it. Admission is acknowledged as soon as a
/// payload is in the queue; the outcome of its delivery is observed by the flush barrier and summarized
/// in a [FlushReport]. Admission never blocks. The queue attempts every payload it admitted: one failed
/// delivery does not stop the batches behind it.
///
/// ## Admission
///
/// The capacity is in bytes and covers everything acknowledged and unfinished, so it bounds the
/// telemetry held in memory during an outage. A payload that does not fit is handled by the overflow
/// policy. `FAIL` returns a retryable refusal and records nothing: the sender is told and may retry, and
/// a successful retry must not later show up as a loss. `DROP_NEWEST` and `DROP_OLDEST` instead
/// acknowledge the payload and discard data, so those drops are losses the queue owns. A payload that
/// cannot be weighed, or is larger than the whole capacity, is refused permanently whatever the policy.
///
/// ## Batching
///
/// The [Backlog] groups payloads into batches as they are admitted, and a worker merges a batch when it
/// takes it, so merging costs the senders nothing. When a batch does not merge into one request within
/// the size cap, because one of its payloads cannot be decoded or because the merged encoding outgrew
/// the sum of its parts, the worker halves it until it does, down to delivering a payload alone as it
/// arrived. A payload that cannot be merged therefore never takes its batch down with it.
///
/// ## Losses
///
/// Data lost after admission is never silent. Each loss is part of the [FlushReport] and is passed to
/// the [QueueObserver], which is where the owner logs and counts it. For a failed delivery the observer
/// runs before the batch is finished, so a caller whose flush has returned also sees the loss in its
/// instruments.
///
/// ## Redelivery
///
/// Without a [RedeliveryPolicy] a request gets one attempt. With one, a retryable rejection is retried
/// by the same worker, which stays occupied for the wait so concurrency never exceeds the consumer
/// count. A permanent rejection, a full acceptance and a partial success are terminal; a partial
/// success is never retried because the accepted items would be delivered twice. The wait is the larger
/// of the jittered backoff and the rejection's retry-after hint, and the request is given up as soon as
/// that wait would pass the policy's elapsed budget. [#drainAndStop] ends redelivery: no new wait
/// starts, a current wait ends, the request that was waiting gets one last attempt, and each request
/// still queued gets exactly one.
///
/// ## Barrier
///
/// A flush closes the batches waiting at that moment, so that later payloads start new ones, and waits
/// for every payload up to the newest. It never waits for a payload admitted after the call, even when
/// workers finish out of order. A flush that drains takes the [LossLedger]'s contents; one that times
/// out takes nothing, so its losses reach the next flush. A batch being redelivered is unfinished, so a
/// flush waits for it up to the flush deadline.
final class DeliveryQueue<T> {

    private static final System.Logger LOG = System.getLogger(DeliveryQueue.class.getName());
    private static final Duration FULL_QUEUE_RETRY_AFTER = Duration.ofMillis(100);
    private static final String EVICTED = "evicted from a full delivery queue by DROP_OLDEST";
    private static final String DISCARDED = "discarded because the delivery queue is full";

    private final DeliveryQueuePolicy policy;
    private final long maxRequestBytes;
    private final @Nullable RedeliveryPolicy redelivery;
    private final PayloadSizer sizer;
    private final SignalConsumer<T> next;
    private final Provenance provenance;
    private final QueueObserver observer;
    private final LossLedger losses = new LossLedger();
    private final List<Thread> workers = new ArrayList<>();
    // Raised once, by drainAndStop or a fatal worker error, to end every redelivery wait.
    private final CountDownLatch stopSignal = new CountDownLatch(1);

    private final ReentrantLock lock = new ReentrantLock();
    /// A batch is ready, one started filling and needs a worker to time it, or admission closed.
    private final Condition work = lock.newCondition();
    /// A batch finished.
    private final Condition progress = lock.newCondition();
    /// Guarded by `lock`.
    private final Backlog<T> backlog;
    /// Guarded by `lock`.
    private boolean accepting = true;

    /// Builds a queue.
    ///
    /// @param policy     the capacity, consumer count, overflow behaviour and batching
    /// @param redelivery the redelivery schedule and budget, or null to attempt each request once
    /// @param sizer      weighs payloads against the capacity and the batch sizes
    /// @param next       the downstream consumer every admitted payload is delivered to
    /// @param provenance the component identity attached to results
    /// @param observer   told of every loss after admission
    DeliveryQueue(
            DeliveryQueuePolicy policy,
            @Nullable RedeliveryPolicy redelivery,
            PayloadSizer sizer,
            SignalConsumer<T> next,
            Provenance provenance,
            QueueObserver observer) {
        this.policy = policy;
        this.maxRequestBytes = policy.batch() == null ? Long.MAX_VALUE : policy.batch().maxBytes();
        this.redelivery = redelivery;
        this.sizer = sizer;
        this.next = next;
        this.provenance = provenance;
        this.observer = observer;
        this.backlog = new Backlog<>(policy);
    }

    /// Starts the virtual delivery workers. Calling this more than once is an error.
    synchronized void start() {
        if (!workers.isEmpty()) {
            throw new IllegalStateException("delivery queue already started");
        }
        for (var i = 0; i < policy.numConsumers(); i++) {
            var worker = Thread.ofVirtual().name("delivery-queue-" + i).unstarted(this::drainLoop);
            workers.add(worker);
            worker.start();
        }
    }

    // --- admission ---

    /// Attempts bounded admission. An acceptance means only that the payload is in the queue, or was
    /// discarded by a drop policy; downstream failures are reported by [#flush(Duration)]. A payload
    /// above the batch size cap is admitted as parts within it, all or none.
    ///
    /// @param metadata the metadata of the client that sent the payload
    /// @param payload  the payload to queue
    /// @return the admission outcome
    DeliveryResult offer(ClientMetadata metadata, Payload<T> payload) {
        List<WeighedPayload<T>> parts;
        try {
            parts = new PayloadSplitter(maxRequestBytes, sizer).split(WeighedPayload.of(payload, sizer));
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
        var partition = partitionOf(metadata);
        var evictedItems = 0L;
        lock.lock();
        try {
            if (!accepting) {
                return DeliveryResult.shuttingDown("delivery queue is shutting down", provenance);
            }
            if (!backlog.hasRoomFor(bytes)) {
                switch (policy.overflow()) {
                    case FAIL -> {
                        return DeliveryResult.throttled(FULL_QUEUE_RETRY_AFTER, "delivery queue full", provenance);
                    }
                    case DROP_NEWEST -> { }
                    case DROP_OLDEST -> {
                        // Recorded before the barrier moves, so a flush the eviction completes reports it.
                        evictedItems = dropped(backlog.makeRoomFor(bytes), EVICTED);
                        progress.signalAll();
                    }
                }
            }
            if (backlog.hasRoomFor(bytes)) {
                var now = System.nanoTime();
                for (var part : parts) {
                    if (backlog.add(part, partition, now)) {
                        work.signal();
                    }
                }
                parts = List.of();
            }
        } finally {
            lock.unlock();
        }
        if (evictedItems > 0) {
            lost(evictedItems, EVICTED);
        }
        if (!parts.isEmpty()) {
            lost(dropped(parts, DISCARDED), DISCARDED);
        }
        return DeliveryResult.accepted(provenance);
    }

    /// The metadata every payload of a batch shares, which is both what keeps batches apart and what a
    /// batch is delivered with: the configured headers and nothing else. The other headers and the
    /// principal describe one sender, and attributing them to the whole batch would route one client's
    /// telemetry as another's. A header the client did not send stays absent, which differs from one it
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
        return new ClientMetadata(Optional.empty(), shared);
    }

    // --- delivery ---

    private void drainLoop() {
        try {
            for (var batch = take(); batch != null; batch = take()) {
                deliver(batch);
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

    private void deliver(Batch<T> batch) {
        var context = ConsumeContext.of(batch.metadata(), Deadline.never());
        // The groups of the batch still to deliver, the next one first.
        var groups = new ArrayDeque<List<WeighedPayload<T>>>();
        groups.push(batch.parts());
        try {
            while (!groups.isEmpty()) {
                var group = groups.element();
                var request = merge(group);
                if (request != null) {
                    settle(request, context);
                    groups.pop();
                } else {
                    groups.pop();
                    groups.push(group.subList(group.size() / 2, group.size()));
                    groups.push(group.subList(0, group.size() / 2));
                }
            }
        } catch (Error fatal) {
            stopAfterFatal(groups, fatal);
            throw fatal;
        } finally {
            finish(List.of(batch));
        }
    }

    /// Merges `group` into one request, or returns null when it must be delivered in smaller groups.
    private @Nullable Payload<T> merge(List<WeighedPayload<T>> group) {
        var first = group.getFirst().payload();
        if (group.size() == 1) {
            return first;
        }
        try {
            var merged = first.mergedWith(group.stream().skip(1).map(WeighedPayload::payload).toList());
            return sizer.sizeOf(merged) <= maxRequestBytes ? merged : null;
        } catch (RuntimeException unmergeable) {
            LOG.log(System.Logger.Level.DEBUG,
                    () -> "delivery queue " + provenance.componentId() + " could not merge " + group.size()
                            + " payloads and will deliver them in smaller groups", unmergeable);
            return null;
        }
    }

    /// Delivers one request, a single attempt or, with redelivery configured, attempts until a terminal
    /// outcome, the elapsed budget, or shutdown ends it, and records what was lost.
    private void settle(Payload<T> request, ConsumeContext context) {
        var startedAt = System.nanoTime();
        var attempts = 0;
        var lastChance = false;
        @Nullable String gaveUp = null;
        DeliveryResult result;
        while (true) {
            attempts++;
            result = attempt(request, context);
            if (redelivery == null || !retryable(result)) {
                break;
            }
            if (lastChance || stopSignal.getCount() == 0) {
                gaveUp = "redelivery stopped by shutdown after " + attempts + " attempts";
                break;
            }
            var delay = redeliveryDelay(redelivery, attempts, ((DeliveryResult.Rejected) result).retryAfter());
            var remainingBudget = redelivery.maxElapsed().minusNanos(System.nanoTime() - startedAt);
            if (delay.compareTo(remainingBudget) > 0) {
                gaveUp = "redelivery budget of " + redelivery.maxElapsed() + " exhausted after " + attempts
                        + " attempts, the next wait of " + delay + " would pass it";
                break;
            }
            try {
                lastChance = stopSignal.await(TimeUnit.NANOSECONDS.convert(delay), TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                gaveUp = "redelivery interrupted after " + attempts + " attempts";
                break;
            }
        }
        var items = request.itemCount();
        losses.record(items, result);
        if (result instanceof DeliveryResult.Rejected rejected) {
            lost(items, (gaveUp != null ? gaveUp + ": " : "downstream rejected the delivery: ") + rejected.message());
        } else if (result instanceof DeliveryResult.Partial partial && partial.rejectedItems() > 0) {
            lost(partial.rejectedItems(), "downstream rejected part of the delivery: " + partial.message());
        }
    }

    private DeliveryResult attempt(Payload<T> request, ConsumeContext context) {
        try {
            var result = next.consume(context, request).toCompletableFuture().join();
            return result != null
                    ? result
                    : DeliveryResult.permanent("downstream returned a null delivery result", provenance);
        } catch (Throwable failure) {
            // Rethrows a fatal error, which ends this worker and the queue with it.
            return DeliveryResult.fromFailure("delivery queue drain", failure, provenance);
        }
    }

    private static boolean retryable(DeliveryResult result) {
        return result instanceof DeliveryResult.Rejected rejected && rejected.disposition() == Disposition.RETRYABLE;
    }

    /// The wait before the next attempt: the larger of the jittered exponential backoff and the
    /// failure's own retry-after hint, as the upstream Collector's retry sender does.
    private static Duration redeliveryDelay(RedeliveryPolicy policy, int attempt, @Nullable Duration retryAfter) {
        var backoff = policy.backoff();
        var capNanos = (double) backoff.max().toNanos();
        var base = Math.min(capNanos, backoff.initial().toNanos() * Math.pow(backoff.multiplier(), attempt - 1));
        var jitter = backoff.jitter();
        var spread = 1.0 - jitter + 2.0 * jitter * ThreadLocalRandom.current().nextDouble();
        // The documented contract of a backoff is that no wait exceeds its cap, jitter included.
        var jittered = Duration.ofNanos(Math.max(1L, (long) Math.min(capNanos, base * spread)));
        return retryAfter != null && retryAfter.compareTo(jittered) > 0 ? retryAfter : jittered;
    }

    // --- losses ---

    /// Records payloads an overflow policy discarded and returns how many items they held. The observer
    /// is told separately, because it must not run under the lock.
    private long dropped(List<WeighedPayload<T>> payloads, String reason) {
        var items = 0L;
        for (var payload : payloads) {
            losses.dropped(payload.items(), () -> new IllegalStateException("telemetry " + reason));
            items += payload.items();
        }
        return items;
    }

    private void lost(long items, String reason) {
        try {
            observer.lost(items, reason);
        } catch (RuntimeException observerFailure) {
            // A broken instrument must not stop the worker that is draining accepted work.
            LOG.log(System.Logger.Level.WARNING,
                    "delivery queue " + provenance.componentId() + " observer failed", observerFailure);
        }
    }

    /// Closes the queue after a fatal error killed a worker: callers cannot queue work that may have no
    /// consumer left, and the undelivered groups of its batch and every waiting batch are lost to the
    /// same failure. A request waiting out a backoff gets its last attempt now rather than holding the
    /// queue open for the rest of its wait.
    private void stopAfterFatal(Deque<List<WeighedPayload<T>>> undelivered, Error fatal) {
        stopAccepting();
        var items = 0L;
        for (var group : undelivered) {
            items += rejected(group, fatal);
        }
        abandonWaiting(items, fatal, "delivery worker died of a fatal error: " + fatal);
    }

    /// Gives up every waiting batch, for a queue that has no worker or no time left to deliver them, and
    /// reports it as one loss together with `items` already recorded.
    private void abandonWaiting(long items, Throwable cause, String reason) {
        List<Batch<T>> abandoned;
        lock.lock();
        try {
            abandoned = backlog.takeAll();
        } finally {
            lock.unlock();
        }
        var total = items;
        for (var batch : abandoned) {
            total += rejected(batch.parts(), cause);
        }
        if (total > 0) {
            lost(total, reason);
        }
        finish(abandoned);
    }

    private long rejected(List<WeighedPayload<T>> payloads, Throwable cause) {
        var items = payloads.stream().mapToLong(WeighedPayload::items).sum();
        losses.rejected(items, cause);
        return items;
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

    // --- flush and shutdown ---

    /// Delivers what waits without further batching, waits for every payload admitted before this call,
    /// then reports every loss not yet reported. The stage fails with a timeout when the barrier cannot
    /// drain before the deadline; its losses stay for the next flush.
    CompletionStage<FlushReport> flush(Duration deadline) {
        if (deadline.isNegative()) {
            throw new IllegalArgumentException("deadline must be non-negative");
        }
        var startedAt = System.nanoTime();
        long barrier;
        lock.lock();
        try {
            backlog.closeAll();
            barrier = backlog.lastSequence();
            work.signalAll();
        } finally {
            lock.unlock();
        }
        var report = new CompletableFuture<FlushReport>();
        Thread.startVirtualThread(() -> {
            if (awaitBarrier(barrier, TimeUnit.NANOSECONDS.convert(deadline) - (System.nanoTime() - startedAt))) {
                report.complete(losses.take());
            } else {
                report.completeExceptionally(new TimeoutException("delivery queue flush deadline exceeded"));
            }
        });
        return report;
    }

    private boolean awaitBarrier(long barrier, long budgetNanos) {
        lock.lock();
        try {
            var remaining = budgetNanos;
            while (!backlog.isFinishedThrough(barrier)) {
                if (remaining <= 0) {
                    return false;
                }
                remaining = progress.awaitNanos(remaining);
            }
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            lock.unlock();
        }
    }

    /// Stops admission, drains the outstanding batches within the deadline, and terminates workers.
    /// Redelivery stops with it: each request gets at most one attempt more, and one whose backoff was
    /// running gets it immediately. A timeout is exceptional; the workers are interrupted and the
    /// batches still waiting for one are lost and reported as such.
    CompletionStage<FlushReport> drainAndStop(Duration deadline) {
        stopAccepting();
        // Return the stage the cleanup completes, not the flush itself, so a caller told of the timeout
        // already finds the abandoned batches counted.
        return flush(deadline).whenComplete((ignored, failure) -> {
            if (failure != null) {
                workers.forEach(Thread::interrupt);
                abandonWaiting(
                        0,
                        new IllegalStateException("delivery queue was not drained before its shutdown deadline: "
                                + failure.getMessage()),
                        "abandoned at shutdown: the delivery queue did not drain before its deadline");
            }
        });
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
        stopSignal.countDown();
    }

    /// The bytes acknowledged and not yet finished with: waiting for a consumer, being delivered, or
    /// waiting out a redelivery backoff. This is the size to watch for an outage.
    long heldBytes() {
        lock.lock();
        try {
            return backlog.heldBytes();
        } finally {
            lock.unlock();
        }
    }
}
