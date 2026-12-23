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

/// Puts a queue in front of any exporter, giving it its own batching and, optionally, its own
/// redelivery. This is the per-destination queue the OTLP specification asks of a client that exports
/// to several destinations, and the upstream Collector's exporter queue: a payload is acknowledged once
/// it is in the queue, merged with others waiting there, delivered by a bounded set of workers, and
/// redelivered on a retryable failure until the [RedeliveryPolicy] runs out. A destination that is down
/// therefore stalls only its own queue, never another destination's, and the sender that was
/// acknowledged does not retry and duplicate the payload at the destinations that already took it.
///
/// The queue is bounded in bytes, as the [PayloadSizer] weighs each payload. A full queue under `FAIL`
/// returns a retryable refusal to the caller and records nothing: the sender owns that retry. Data lost
/// after the acknowledgement is reported to the [QueueObserver] and is part of the flush report and of
/// the failure [#shutdown] ends with.
///
/// With a [dev.nthings.otlp4j.core.policy.PersistencePolicy] the queue keeps its payloads on disk. It
/// then acknowledges a payload once it is written, starts by delivering what an earlier run left, and on
/// shutdown leaves what is not delivered to the next start instead of losing it. Flush first to deliver
/// everything before stopping.
///
/// The wrapped exporter's lifecycle is driven from here: it is started before the queue's workers, and
/// shut down after the queue has drained, within whatever remains of the shutdown budget even when the
/// drain failed or ran out of time. The exporter declares no capability the graph reads beyond being an
/// [Exporter], so there is nothing to pass through.
///
/// @param <T> the signal's domain batch type
public final class QueuedExporter<T> implements Exporter<T> {

    private final Exporter<T> delegate;
    private final DeliveryQueue<T> queue;
    private final QueueObserver observer;
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final Provenance provenance;

    private volatile GatewayMetrics.@Nullable Registration size;

    /// Wraps `delegate` in a queue of its own.
    ///
    /// @param delegate   the exporter that delivers each request the queue makes
    /// @param policy     the queue capacity, consumer count, overflow behaviour, batching and persistence
    /// @param redelivery how a retryable failure is redelivered, or null to attempt each request once
    /// @param sizer      weighs payloads against the capacity and the batch sizes; it runs on the caller
    ///                   for an arriving payload and on a worker for a merged one
    /// @param codec      encodes payloads for the disk; required with a persistence policy, unused without
    /// @param provenance the component identity stamped on results the queue produces, which also names the
    ///                   queue's directory
    /// @param observer   told of losses, refusals, restarts and the queue size
    public QueuedExporter(
            Exporter<T> delegate,
            DeliveryQueuePolicy policy,
            @Nullable RedeliveryPolicy redelivery,
            PayloadSizer sizer,
            @Nullable PayloadCodec<T> codec,
            Provenance provenance,
            QueueObserver observer) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.provenance = Objects.requireNonNull(provenance, "provenance");
        this.observer = Objects.requireNonNull(observer, "observer");
        this.queue = new DeliveryQueue<>(
                Objects.requireNonNull(policy, "policy"), redelivery,
                Objects.requireNonNull(sizer, "sizer"), storage(policy, codec, provenance),
                delegate, provenance, observer);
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

    /// Offers the payload to the queue and acknowledges it on admission. Ownership transfers at the
    /// acknowledgement, so the submission's deadline and cancellation end there, while the queued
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
        if (result instanceof DeliveryResult.Rejected refusal) {
            observer.refused(data.itemCount(), refusal);
        }
        return CompletableFuture.completedFuture(result);
    }

    @Override
    public void start() throws Exception {
        delegate.start();
        queue.start();
        size = observer.size(queue::heldBytes);
    }

    /// Flushes the queue, then the wrapped exporter, and combines their reports. The order matters: the
    /// wrapped exporter has nothing to flush for a payload until the queue has delivered it.
    @Override
    public FlushReport flush(TimeBudget budget) throws Exception {
        return queue.flush(budget).plus(delegate.flush(budget));
    }

    /// Drains the queue, or leaves what it holds on disk when it is persistent, then shuts the wrapped
    /// exporter down with what remains of the budget, even when the drain failed or ran out of time, so
    /// the destination is always released.
    ///
    /// @throws Exception when the drain failed, anything acknowledged was lost, or the wrapped exporter
    ///                   could not shut down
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
