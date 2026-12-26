package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.delivery.storage.DiskStorage;
import dev.nthings.otlp4j.core.delivery.storage.MemoryStorage;
import dev.nthings.otlp4j.core.delivery.storage.PayloadSizer;
import dev.nthings.otlp4j.core.delivery.storage.QueueId;
import dev.nthings.otlp4j.core.delivery.storage.QueueStorage;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.SignalData;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jspecify.annotations.Nullable;

/// Puts a queue in front of an exporter. The queue acknowledges a payload once it holds it, merges it with others,
/// delivers it, and delivers it again after a retryable failure until the redelivery of its [QueuePolicy] runs out. A
/// destination that is down therefore holds up only its own queue, and no sender repeats a payload that other
/// destinations already have.
///
/// The queue holds payloads as its [PayloadCodec] encodes them, in memory as on disk, so its capacity is about the
/// memory or the space they take. The exporter is given what the codec decodes.
///
/// A payload the queue refuses is the sender's to repeat. One it loses after the acknowledgement is logged, counted,
/// and reported by the next flush or the failure [#shutdown] ends with.
///
/// With a [dev.nthings.otlp4j.core.policy.PersistencePolicy] the payloads are on disk, and a shutdown leaves what is
/// not delivered to the next start. Flush first to deliver everything.
///
/// The queue drives the lifecycle of the exporter: it starts it before delivering anything and shuts it down last,
/// whatever fails before.
public final class QueuedExporter<T extends SignalData> implements Exporter<T> {

    private final Exporter<T> delegate;
    private final DeliveryQueue<T> queue;
    private final QueueMetrics metrics;
    private final Clock clock;
    private final AtomicBoolean stopping = new AtomicBoolean();

    private volatile GatewayMetrics.@Nullable Registration size;

    /// @param delegate delivers the requests the queue makes
    /// @param ctx      the context the exporter is created with
    /// @param codec    encodes payloads, to weigh them against the limits of `policy` and to hold them
    public QueuedExporter(
            Exporter<T> delegate, ComponentContext ctx, Signal<T> signal, QueuePolicy policy, PayloadCodec<T> codec) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(codec, "codec");
        var id = new QueueId(ctx.id(), Objects.requireNonNull(signal, "signal"));
        this.metrics = new QueueMetrics(ctx.metrics(), id);
        this.clock = ctx.clock();
        this.queue = new DeliveryQueue<>(policy,
                policy.persistence() == null ? EntryLimits.inMemory() : EntryLimits.onDisk(),
                policy.persistence() == null ? PayloadSizer.replacing(codec) : PayloadSizer.encoding(codec),
                storage(policy, codec, id), delegate, id, metrics);
    }

    private static <T extends SignalData> QueueStorage<T> storage(
            QueuePolicy policy, PayloadCodec<T> codec, QueueId id) {
        var persistence = policy.persistence();
        return persistence == null
                ? new MemoryStorage<>()
                : DiskStorage.of(persistence, policy.capacityBytes(), id, codec);
    }

    /// Queues the payload. The deadline and the cancellation of `context` end with the acknowledgement; the
    /// delivery goes on.
    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> data) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(data, "data");
        if (context.deadline().isExpired(clock)) {
            return DeliveryResult.timedOut("submission deadline elapsed");
        }
        var result = queue.offer(context, data);
        return result instanceof DeliveryResult.Rejected refusal
                ? refuse(data, refusal)
                : result;
    }

    @Override
    public boolean answersAtOnce() {
        return true;
    }

    /// Answers a payload with `refusal`, counted like a refusal of the queue. It is for a decorator that finds a
    /// payload unfit before the queue sees it.
    public DeliveryResult refuse(Payload<T> data, DeliveryResult.Rejected refusal) {
        metrics.refused(data.itemCount());
        return refusal;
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
