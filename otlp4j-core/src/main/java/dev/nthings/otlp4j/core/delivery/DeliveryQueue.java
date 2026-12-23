package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.LossLedger;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadSizer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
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
/// telemetry held during an outage. A payload that does not fit is handled by the overflow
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
/// ## Storage
///
/// A [QueueStorage] holds the payloads from admission until they are finished: delivered, lost, or
/// discarded. When it is durable, a payload is stored before it is acknowledged, a payload that cannot be
/// stored is refused retryably, and [#start] first queues what an earlier run left. A payload from a run
/// with a larger size cap is split when it is delivered. Shutdown then loses nothing it does not have to:
/// it lets the attempts already running end and leaves everything else to the next start, whose
/// redelivery budget starts afresh. A request that was delivered but not yet finished when the process
/// died is delivered again.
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
/// still queued gets exactly one. With durable storage they stay there instead.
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
    private final QueueStorage<T> storage;
    private final SignalConsumer<T> next;
    private final Provenance provenance;
    private final QueueObserver observer;
    private final LossLedger losses = new LossLedger();
    private final List<Thread> workers = new ArrayList<>();
    // Raised once, by drainAndStop or a fatal worker error, to end every redelivery wait.
    private final CountDownLatch stopSignal = new CountDownLatch(1);
    /// Whether shutdown is past recording the outcome of an attempt.
    private volatile boolean storageClosed;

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
    /// @param storage    holds the admitted payloads
    /// @param next       the downstream consumer every admitted payload is delivered to
    /// @param provenance the component identity attached to results
    /// @param observer   told of every loss after admission
    DeliveryQueue(
            DeliveryQueuePolicy policy,
            @Nullable RedeliveryPolicy redelivery,
            PayloadSizer sizer,
            QueueStorage<T> storage,
            SignalConsumer<T> next,
            Provenance provenance,
            QueueObserver observer) {
        this.policy = policy;
        this.maxRequestBytes = policy.batch() == null ? Long.MAX_VALUE : policy.batch().maxBytes();
        this.redelivery = redelivery;
        this.sizer = sizer;
        this.storage = storage;
        this.next = next;
        this.provenance = provenance;
        this.observer = observer;
        this.backlog = new Backlog<>(policy);
    }

    /// Queues what an earlier run left in the storage and starts the virtual delivery workers. Calling
    /// this more than once is an error.
    ///
    /// @throws UncheckedIOException when the storage cannot be opened
    synchronized void start() {
        if (!workers.isEmpty()) {
            throw new IllegalStateException("delivery queue already started");
        }
        recover();
        for (var i = 0; i < policy.numConsumers(); i++) {
            var worker = Thread.ofVirtual().name("delivery-queue-" + i).unstarted(this::drainLoop);
            workers.add(worker);
            worker.start();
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
                backlog.add(entry.payload(), partitionOf(entry.metadata()), now);
            }
        } finally {
            lock.unlock();
        }
        observed(() -> observer.recovered(recovered.stream().mapToLong(entry -> entry.payload().items()).sum()));
    }

    // --- admission ---

    /// Attempts bounded admission. An acceptance means only that the payload is in the queue, stored as
    /// durably as its storage promises, or was discarded by a drop policy; downstream failures are
    /// reported by [#flush(Duration)]. A payload above the batch size cap is admitted as parts within it,
    /// all or none.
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
        QueueStorage.Prepared<T> prepared;
        try {
            prepared = storage.prepare(parts, partition);
        } catch (RuntimeException unusable) {
            return DeliveryResult.permanentFrom("failed to store the payload", unusable, provenance);
        }
        var evictedItems = 0L;
        @Nullable List<? extends StoredPayload<T>> stored = null;
        @Nullable IOException unstorable = null;
        lock.lock();
        try {
            if (!accepting) {
                return DeliveryResult.shuttingDown("delivery queue is shutting down", provenance);
            }
            var fits = policy.overflow() == OverflowPolicy.DROP_OLDEST
                    ? backlog.canMakeRoomFor(bytes)
                    : backlog.hasRoomFor(bytes);
            if (!fits && policy.overflow() == OverflowPolicy.FAIL) {
                return DeliveryResult.throttled(FULL_QUEUE_RETRY_AFTER, "delivery queue full", provenance);
            }
            if (fits) {
                // Before the eviction, so that a payload that cannot be stored costs no other its place.
                stored = prepared.store();
                var evicted = backlog.makeRoomFor(bytes);
                if (!evicted.isEmpty()) {
                    // Recorded before the barrier moves, so a flush the eviction completes reports it.
                    evictedItems = dropped(evicted, EVICTED);
                    storage.remove(evicted);
                    progress.signalAll();
                }
                var now = System.nanoTime();
                for (var part : stored) {
                    if (backlog.add(part, partition, now)) {
                        work.signal();
                    }
                }
            }
        } catch (IOException failure) {
            unstorable = failure;
        } finally {
            lock.unlock();
        }
        if (evictedItems > 0) {
            lost(evictedItems, EVICTED);
        }
        if (stored != null) {
            try {
                // Outside the lock, so that waiting for the device holds up neither the workers nor the
                // senders that will share the next wait. A worker may already be delivering the payload: if
                // this fails, its sender is told to retry and the destination may see it twice.
                storage.commit(stored);
            } catch (IOException failure) {
                unstorable = failure;
            }
        }
        if (unstorable != null) {
            return DeliveryResult.retryable(
                    "the delivery queue could not store the payload: " + unstorable, unstorable, provenance);
        }
        if (stored == null) {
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

    /// A stored payload and what it holds, read once for however many groups its batch is divided into.
    private record Loaded<T>(StoredPayload<T> stored, Payload<T> payload) {}

    private void deliver(Batch<T> batch) {
        var context = ConsumeContext.of(batch.metadata(), Deadline.never());
        // The groups of the batch still to deliver, the next one first.
        var groups = new ArrayDeque<List<Loaded<T>>>();
        try {
            var loaded = load(batch.parts());
            if (!loaded.isEmpty()) {
                groups.push(loaded);
            }
            while (!groups.isEmpty() && !leavesTheRest()) {
                var group = groups.element();
                var requests = requests(group);
                if (requests.isEmpty()) {
                    groups.pop();
                    groups.push(group.subList(group.size() / 2, group.size()));
                    groups.push(group.subList(0, group.size() / 2));
                } else if (requests.stream().allMatch(request -> settle(request, context))) {
                    storage.remove(group.stream().map(Loaded::stored).toList());
                    groups.pop();
                }
            }
        } catch (Error fatal) {
            stopAfterFatal(groups, fatal);
            throw fatal;
        } finally {
            finish(List.of(batch));
        }
    }

    /// Whether the queue is stopping and its storage keeps what is not delivered for the next start.
    private boolean leavesTheRest() {
        return storage.isDurable() && stopSignal.getCount() == 0;
    }

    /// Reads the payloads of a batch. One that cannot be read back is lost without the others.
    private List<Loaded<T>> load(List<StoredPayload<T>> parts) {
        var loaded = new ArrayList<Loaded<T>>(parts.size());
        for (var part : parts) {
            try {
                loaded.add(new Loaded<>(part, part.load()));
            } catch (IOException | RuntimeException unreadable) {
                if (leavesTheRest()) {
                    // The storage may have been closed under a worker that outlived the shutdown.
                    return List.of();
                }
                losses.rejected(part.items(), unreadable);
                lost(part.items(), "could not be read back from the queue storage: " + unreadable);
                storage.remove(List.of(part));
            }
        }
        return loaded;
    }

    /// The requests that deliver `group`: its payloads merged into one, or none when it must be delivered
    /// in smaller groups. Only a payload on its own can take several.
    private List<Payload<T>> requests(List<Loaded<T>> group) {
        if (group.size() == 1) {
            return withinLimit(group.getFirst());
        }
        try {
            var merged = group.getFirst().payload()
                    .mergedWith(group.stream().skip(1).map(Loaded::payload).toList());
            return sizer.sizeOf(merged) <= maxRequestBytes ? List.of(merged) : List.of();
        } catch (RuntimeException unmergeable) {
            LOG.log(System.Logger.Level.DEBUG,
                    () -> "delivery queue " + provenance.componentId() + " could not merge " + group.size()
                            + " payloads and will deliver them in smaller groups", unmergeable);
            return List.of();
        }
    }

    /// Splits a payload that an earlier run admitted under a larger request limit. The payload is finished
    /// once all its parts are, so a restart in between delivers all of them again.
    private List<Payload<T>> withinLimit(Loaded<T> loaded) {
        var whole = new WeighedPayload<>(loaded.payload(), loaded.stored().bytes());
        try {
            return new PayloadSplitter(maxRequestBytes, sizer).split(whole).stream()
                    .map(WeighedPayload::payload).toList();
        } catch (RuntimeException indivisible) {
            LOG.log(System.Logger.Level.DEBUG,
                    () -> "delivery queue " + provenance.componentId()
                            + " could not split a payload and will deliver it as it is", indivisible);
            return List.of(loaded.payload());
        }
    }

    /// Delivers one request, a single attempt or, with redelivery configured, attempts until a terminal
    /// outcome, the elapsed budget, or shutdown ends it, and records what was lost.
    ///
    /// @return whether the queue is finished with the request, rather than leaving it to the next start
    private boolean settle(Payload<T> request, ConsumeContext context) {
        var startedAt = System.nanoTime();
        var attempts = 0;
        var lastChance = false;
        @Nullable String gaveUp = null;
        DeliveryResult result;
        while (true) {
            attempts++;
            result = attempt(request, context);
            if (leavesTheRest() && (retryable(result) || storageClosed)) {
                // An answer after the storage has closed cannot be recorded. The next start delivers the
                // request again, so a rejection is not a loss yet.
                return false;
            }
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
                if (lastChance && storage.isDurable()) {
                    return false;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (leavesTheRest()) {
                    return false;
                }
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
        return true;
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
    private long dropped(List<? extends StoredPayload<T>> payloads, String reason) {
        var items = 0L;
        for (var payload : payloads) {
            losses.dropped(payload.items(), () -> new IllegalStateException("telemetry " + reason));
            items += payload.items();
        }
        return items;
    }

    private void lost(long items, String reason) {
        observed(() -> observer.lost(items, reason));
    }

    private void observed(Runnable event) {
        try {
            event.run();
        } catch (RuntimeException observerFailure) {
            // A broken instrument must not stop the worker that is draining accepted work.
            LOG.log(System.Logger.Level.WARNING,
                    "delivery queue " + provenance.componentId() + " observer failed", observerFailure);
        }
    }

    /// Closes the queue after a fatal error killed a worker: callers cannot queue work that may have no
    /// consumer left, and the undelivered groups of its batch and every waiting batch are lost to the
    /// same failure, or left to the next start when the storage is durable. A request waiting out a
    /// backoff gets its last attempt now rather than holding the queue open for the rest of its wait.
    private void stopAfterFatal(Deque<List<Loaded<T>>> undelivered, Error fatal) {
        stopAccepting();
        var reason = "delivery worker died of a fatal error: " + fatal;
        if (storage.isDurable()) {
            // Nothing is lost, but a flush must not report that everything was delivered.
            losses.add(new FlushReport(0, 0, 1, fatal));
            LOG.log(System.Logger.Level.ERROR, "delivery queue " + provenance.componentId()
                    + " stopped and keeps its payloads for the next start: " + reason);
            finish(takeWaiting());
            return;
        }
        var items = 0L;
        for (var group : undelivered) {
            items += rejected(group.stream().map(Loaded::stored).toList(), fatal);
        }
        abandonWaiting(items, fatal, reason);
    }

    /// Gives up every waiting batch, for a queue that has no worker or no time left to deliver them, and
    /// reports it as one loss together with `items` already recorded.
    private void abandonWaiting(long items, Throwable cause, String reason) {
        var abandoned = takeWaiting();
        var total = items;
        for (var batch : abandoned) {
            total += rejected(batch.parts(), cause);
        }
        if (total > 0) {
            lost(total, reason);
        }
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

    private long rejected(List<StoredPayload<T>> payloads, Throwable cause) {
        var items = payloads.stream().mapToLong(StoredPayload::items).sum();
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
    ///
    /// With durable storage this only waits for the attempts that are running. Everything else stays in
    /// the storage, which is closed, and so does a request whose attempt outlasts the deadline, so
    /// running out of time is not exceptional.
    CompletionStage<FlushReport> drainAndStop(Duration deadline) {
        stopAccepting();
        if (storage.isDurable()) {
            finish(takeWaiting());
        }
        // Return the stage the cleanup completes, not the flush itself, so a caller told of the timeout
        // already finds the abandoned batches counted.
        return flush(deadline).handle((report, failure) -> {
            // Before the workers are interrupted, so that an attempt the interruption ends is not recorded.
            storageClosed = true;
            var kept = storage.close();
            if (failure != null) {
                workers.forEach(Thread::interrupt);
            }
            if (storage.isDurable()) {
                if (kept > 0) {
                    observed(() -> observer.kept(kept));
                }
                return report != null ? report : losses.take();
            }
            if (failure != null) {
                abandonWaiting(
                        0,
                        new IllegalStateException("delivery queue was not drained before its shutdown deadline: "
                                + failure.getMessage()),
                        "abandoned at shutdown: the delivery queue did not drain before its deadline");
                throw new CompletionException(failure);
            }
            return report;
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
