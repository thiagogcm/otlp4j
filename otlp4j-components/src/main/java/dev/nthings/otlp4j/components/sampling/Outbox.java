package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.LossLedger;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.telemetry.LogThrottle;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// The spans of kept traces on their way to the next component.
///
/// Spans leave together only when their clients sent the same headers, so that a component further on can still tell the
/// clients apart. When the next component refuses spans for now, those of the same client wait and are tried again. When
/// it takes less at once, they leave in smaller batches.
///
/// Several threads may add spans while one delivers.
final class Outbox {

    private static final Logger log = LoggerFactory.getLogger(Outbox.class);

    /// Stays below the usual limit of 4 MiB for a request, for an exporter that does not divide what it gets.
    private static final int MAX_BATCH_SPANS = 4096;

    /// The wait after a refusal that names none.
    private static final Duration RETRY_WAIT = Duration.ofSeconds(1);

    /// What became of a batch.
    private enum Outcome {
        /// Delivered or lost.
        DONE,
        /// It waits for another attempt.
        REFUSED,
        /// It waits to leave in smaller batches.
        DIVIDED
    }

    private record Kept(Arrival.Fragment fragment, Threshold threshold) {}

    private static final class Lane {

        final ClientMetadata client;
        final Deque<Kept> waiting = new ArrayDeque<>();
        long nextAttempt = System.nanoTime();

        /// Lower than the most a batch may hold once the next component found one too large, until the lane is empty.
        int maxSpans = MAX_BATCH_SPANS;

        Lane(ClientMetadata client) {
            this.client = client;
        }

        long nanosToNextAttempt() {
            return Math.max(0, nextAttempt - System.nanoTime());
        }
    }

    private final ComponentId sampler;
    private final Downstream<TracesData> next;
    private final HeldMemory memory;
    private final LossLedger losses = new LossLedger();
    private final LogThrottle refusals = new LogThrottle();

    // The monitor of the outbox guards the lanes and what they contain.
    private final Map<ClientMetadata, Lane> lanes = new LinkedHashMap<>();

    Outbox(ComponentId sampler, Downstream<TracesData> next, HeldMemory memory) {
        this.sampler = sampler;
        this.next = next;
        this.memory = memory;
    }

    /// What was lost and has not been reported.
    LossLedger losses() {
        return losses;
    }

    synchronized void add(Arrival.Fragment fragment, Threshold threshold) {
        lanes.computeIfAbsent(fragment.request().client(), Lane::new).waiting.add(new Kept(fragment, threshold));
    }

    synchronized boolean isEmpty() {
        return lanes.isEmpty();
    }

    /// How long until the next attempt can be made, zero when one can be made now. The outbox must not be empty.
    synchronized long nanosToNextAttempt() {
        return lanes.values().stream().mapToLong(Lane::nanosToNextAttempt).min().getAsLong();
    }

    /// Makes the next attempt possible now for every client.
    synchronized void retryNow() {
        lanes.values().forEach(lane -> lane.nextAttempt = System.nanoTime());
    }

    /// Hands on the spans of every client that need not wait for another attempt. Only one thread may do so at a time.
    ///
    /// @return whether any left
    boolean deliver(Deadline deadline) throws InterruptedException {
        var left = false;
        for (var lane : ready()) {
            for (var batch = take(lane); !batch.isEmpty(); batch = take(lane)) {
                var outcome = deliver(lane, batch, deadline);
                if (outcome == Outcome.REFUSED) {
                    break;
                }
                left |= outcome == Outcome.DONE;
            }
        }
        return left;
    }

    private synchronized List<Lane> ready() {
        return lanes.values().stream().filter(lane -> lane.nanosToNextAttempt() == 0).toList();
    }

    /// Takes the next batch of a lane, and removes the lane once there is none.
    private synchronized List<Kept> take(Lane lane) {
        var batch = new ArrayList<Kept>();
        var spans = 0;
        while (!lane.waiting.isEmpty()) {
            var count = lane.waiting.element().fragment().spanCount();
            if (!batch.isEmpty() && spans + count > lane.maxSpans) {
                break;
            }
            batch.add(lane.waiting.remove());
            spans += count;
        }
        if (batch.isEmpty()) {
            lanes.remove(lane.client);
        }
        return batch;
    }

    private synchronized void putBack(Lane lane, List<Kept> batch) {
        batch.reversed().forEach(lane.waiting::addFirst);
    }

    private Outcome deliver(Lane lane, List<Kept> batch, Deadline deadline) throws InterruptedException {
        var spans = batch.stream().mapToInt(kept -> kept.fragment().spanCount()).sum();
        DeliveryResult result;
        try {
            var origins = batch.stream()
                    .flatMap(kept -> kept.fragment().request().origins().stream()).distinct().toList();
            result = next.consume(new ConsumeContext(lane.client, deadline, origins), Payload.of(merge(batch)));
        } catch (Throwable failure) {
            // Nobody knows whether they arrived. The spans are acknowledged, so they are sent again.
            putBack(lane, batch);
            throw failure;
        }
        if (result instanceof DeliveryResult.Rejected rejected && rejected.isRetryable()) {
            putBack(lane, batch);
            var wait = rejected.retryAfter() == null ? RETRY_WAIT : rejected.retryAfter();
            synchronized (this) {
                lane.nextAttempt = System.nanoTime() + wait.toNanos();
            }
            refusals.warn(log).log("Tail sampler {} keeps {} spans for another attempt in {}, because of the result {}",
                    sampler, spans, wait, result);
            return Outcome.REFUSED;
        }
        if (result instanceof DeliveryResult.Rejected rejected
                && rejected.reason() == DeliveryReason.TOO_LARGE
                && batch.size() > 1) {
            // The sampler merged the traces, so their size together must not cost those that pass on their own.
            putBack(lane, batch);
            synchronized (this) {
                lane.maxSpans = spans / 2;
            }
            return Outcome.DIVIDED;
        }
        if (!(result instanceof DeliveryResult.Accepted)) {
            log.warn("Tail sampler {} delivered {} spans, with the result {}", sampler, spans, result);
            losses.record(spans, result);
        }
        batch.forEach(kept -> memory.release(kept.fragment()));
        return Outcome.DONE;
    }

    private static TracesData merge(List<Kept> batch) {
        var groups = new SpanGroups();
        for (var kept : batch) {
            for (var resource : kept.fragment().spans().resourceSpans()) {
                for (var scope : resource.scopeSpans()) {
                    var spans = groups.like(resource, scope);
                    scope.spans().forEach(span -> spans.add(SpanSampling.mark(span, kept.threshold())));
                }
            }
        }
        return groups.toData();
    }

    /// Gives up what has not left and records it as lost.
    synchronized void abandon() {
        for (var lane : lanes.values()) {
            var spans = lane.waiting.stream().mapToLong(kept -> kept.fragment().spanCount()).sum();
            losses.rejected(spans, new IllegalStateException("the next component did not take the spans in time"));
            lane.waiting.forEach(kept -> memory.release(kept.fragment()));
        }
        lanes.clear();
    }
}
