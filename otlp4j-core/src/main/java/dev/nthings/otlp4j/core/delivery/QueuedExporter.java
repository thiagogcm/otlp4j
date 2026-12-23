package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.delivery.storage.DiskStorage;
import dev.nthings.otlp4j.core.delivery.storage.MemoryStorage;
import dev.nthings.otlp4j.core.delivery.storage.QueueStorage;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.core.signal.PayloadSizer;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jspecify.annotations.Nullable;

/// Puts a queue in front of an exporter. The queue acknowledges a payload once it holds it, merges it with others,
/// delivers it, and delivers it again after a retryable failure until the [RedeliveryPolicy] runs out. A
/// destination that is down therefore holds up only its own queue, and no sender repeats a payload that other
/// destinations already have.
///
/// A payload the queue refuses is the sender's to repeat. One it loses after the acknowledgement is logged, counted,
/// and reported by the next flush or the failure [#shutdown] ends with.
///
/// With a [dev.nthings.otlp4j.core.policy.PersistencePolicy] the payloads are on disk, and a shutdown leaves what is
/// not delivered to the next start. Flush first to deliver everything.
///
/// The queue drives the lifecycle of the exporter: it starts it before delivering anything and shuts it down last,
/// whatever fails before.
public final class QueuedExporter<T> implements Exporter<T> {

    private final Exporter<T> delegate;
    private final DeliveryQueue<T> queue;
    private final QueueMetrics metrics;
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final Provenance provenance;

    private volatile GatewayMetrics.@Nullable Registration size;

    /// @param delegate   delivers the requests the queue makes
    /// @param redelivery how a request that failed retryably is repeated, or null to attempt each once
    /// @param sizer      weighs payloads against the limits of `policy`
    /// @param codec      encodes payloads for the disk, or null for a queue in memory
    /// @param provenance the exporter and signal the results name, and the name of the queue on disk
    /// @param metrics    counts what the queue refuses and loses, and reports its size
    public QueuedExporter(
            Exporter<T> delegate,
            DeliveryQueuePolicy policy,
            @Nullable RedeliveryPolicy redelivery,
            PayloadSizer sizer,
            @Nullable PayloadCodec<T> codec,
            Provenance provenance,
            GatewayMetrics metrics) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.provenance = Objects.requireNonNull(provenance, "provenance");
        this.metrics = new QueueMetrics(Objects.requireNonNull(metrics, "metrics"), provenance);
        this.queue = new DeliveryQueue<>(
                Objects.requireNonNull(policy, "policy"), redelivery,
                Objects.requireNonNull(sizer, "sizer"), storage(policy, codec, provenance),
                delegate, provenance, this.metrics);
    }

    private static <T> QueueStorage<T> storage(
            DeliveryQueuePolicy policy, @Nullable PayloadCodec<T> codec, Provenance provenance) {
        var persistence = policy.persistence();
        if (persistence == null) {
            return new MemoryStorage<>();
        }
        return DiskStorage.of(persistence, policy.capacityBytes(), provenance,
                Objects.requireNonNull(codec, "a persistent queue needs a codec"));
    }

    /// Queues the payload. The deadline and the cancellation of `context` end with the acknowledgement; the
    /// delivery goes on.
    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(data, "data");
        if (context.isCancelled()) {
            return CompletableFuture.completedFuture(DeliveryResult.permanent("submission is cancelled", provenance));
        }
        if (context.deadline().isExpired(Clock.systemUTC())) {
            return CompletableFuture.completedFuture(
                    DeliveryResult.timedOut("submission deadline elapsed", provenance));
        }
        var result = queue.offer(context.metadata(), data);
        return result instanceof DeliveryResult.Rejected refusal
                ? refuse(data, refusal)
                : CompletableFuture.completedFuture(result);
    }

    /// Answers a payload with `refusal`, counted like a refusal of the queue. It is for a decorator that finds a
    /// payload unfit before the queue sees it.
    public CompletionStage<DeliveryResult> refuse(Payload<T> data, DeliveryResult.Rejected refusal) {
        metrics.refused(data.itemCount());
        return CompletableFuture.completedFuture(refusal);
    }

    @Override
    public void start() throws Exception {
        delegate.start();
        queue.start();
        size = metrics.heldBytes(queue::heldBytes);
    }

    @Override
    public FlushReport flush(TimeBudget budget) throws Exception {
        return queue.flush(budget).plus(delegate.flush(budget));
    }

    /// @throws Exception when anything acknowledged was lost or the exporter could not shut down
    @Override
    public void shutdown(TimeBudget budget) throws Exception {
        if (!stopping.compareAndSet(false, true)) {
            return;
        }
        // Closed in reverse order: the destination is released last, whatever fails before it.
        try (AutoCloseable _ = () -> delegate.shutdown(budget);
                var _ = size) {
            var report = queue.drainAndStop(budget);
            if (!report.isSuccess()) {
                throw new IllegalStateException(
                        "the exporter queue lost telemetry: " + report, report.firstFailure());
            }
        }
    }

    @Override
    public String toString() {
        return "QueuedExporter(" + delegate + ")";
    }
}
