package dev.nthings.otlp4j.components.connector;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.LossLedger;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Metric.AggregationTemporality;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Aggregates the spans it consumes and emits their metrics every interval, on a flush, and at shutdown.
///
/// Spans are acknowledged once they are aggregated, so the outcome of an emission cannot reach their
/// sender. It is logged, and what it lost is part of the next flush report or fails the shutdown. A
/// cumulative emission that fails loses nothing while the connector runs, because the next one covers
/// it. A delta emission that fails retryably is merged into the next one.
///
/// Emissions run one at a time, so points of one series arrive in order.
final class SpanMetricsConnector implements Connector<TracesData> {

    private static final Logger log = LoggerFactory.getLogger(SpanMetricsConnector.class);

    private final ComponentId id;
    private final SpanMetrics settings;
    private final SpanAggregation aggregation;
    private final Downstream<MetricsData> next;
    private final Clock clock;
    private final ScheduledExecutorService timer;
    private final ReentrantLock emitting = new ReentrantLock();
    private final LossLedger losses = new LossLedger();

    // The monitor of the series guards both fields. Every request takes it, so little is done while it is held.
    private final SeriesTable series;
    private boolean closed;

    SpanMetricsConnector(ComponentContext ctx, SpanMetrics settings, Downstream<MetricsData> next) {
        this.id = ctx.id();
        this.settings = settings;
        this.aggregation = new SpanAggregation(settings);
        this.next = next;
        this.clock = ctx.clock();
        this.series = new SeriesTable(settings, UUID.randomUUID().toString(), now());
        this.timer = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().name("span-metrics-" + ctx.id()).factory());
    }

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<TracesData> data) {
        var arrived = aggregation.of(data.data());
        synchronized (series) {
            if (closed) {
                return DeliveryResult.shuttingDown("span metrics connector is shutting down");
            }
            series.add(arrived, now());
        }
        return DeliveryResult.accepted();
    }

    /// The spans are only aggregated here.
    @Override
    public boolean answersAtOnce() {
        return true;
    }

    @Override
    public void start() {
        var interval = TimeUnit.NANOSECONDS.convert(settings.interval());
        timer.scheduleWithFixedDelay(this::emitPeriodically, interval, interval, TimeUnit.NANOSECONDS);
    }

    private void emitPeriodically() {
        emitting.lock();
        try {
            emit(ConsumeContext.defaults(), false);
        } catch (Throwable failure) {
            // Escaping would end the periodic emission without a trace.
            log.error("Span metrics connector {} failed to emit", id, failure);
        } finally {
            emitting.unlock();
        }
    }

    /// Emits what has been aggregated and reports whether it was delivered, together with earlier losses.
    @Override
    public FlushReport flush(TimeBudget budget) throws InterruptedException, TimeoutException {
        if (!emitting.tryLock(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
            throw new TimeoutException("an earlier emission has not ended");
        }
        try {
            emit(ConsumeContext.within(budget.remaining()), true);
            return losses.take();
        } finally {
            emitting.unlock();
        }
    }

    /// Refuses further spans and emits the last window. When an earlier emission outlasts the budget, the
    /// last one follows it and gets as much time as the shutdown had.
    @Override
    public void shutdown(TimeBudget budget) throws InterruptedException {
        var allowance = budget.remaining();
        synchronized (series) {
            if (closed) {
                return;
            }
            closed = true;
        }
        timer.shutdown();
        emitting.lock();
        try {
            emit(ConsumeContext.within(allowance), true);
        } finally {
            emitting.unlock();
        }
        var lost = losses.take();
        if (!lost.isSuccess()) {
            throw new IllegalStateException("span metrics were lost: " + lost, lost.firstFailure());
        }
    }

    /// Delivers the metrics of the current window and starts the next one.
    ///
    /// @param reported whether the caller reports the outcome, so that it is recorded even when the next
    ///                 emission can make up for it
    private void emit(ConsumeContext context, boolean reported) throws InterruptedException {
        SeriesTable.Emission emission;
        synchronized (series) {
            emission = series.emit(now());
        }
        var payload = Payload.of(emission.metrics().get());
        if (payload.itemCount() == 0) {
            return;
        }
        DeliveryResult result;
        try {
            result = next.consume(context, payload);
        } catch (InterruptedException | Error failure) {
            // Nobody knows whether it arrived. The spans are acknowledged, so the next emission covers them.
            synchronized (series) {
                series.restore(emission);
            }
            throw failure;
        }
        if (!(result instanceof DeliveryResult.Accepted)) {
            log.warn("Span metrics connector {} emitted {} metric points, with the result {}",
                    id, payload.itemCount(), result);
        }
        // A partial success without rejected items is a warning about points that were all accepted.
        if (result instanceof DeliveryResult.Accepted
                || result instanceof DeliveryResult.Partial partial && partial.rejectedItems() == 0) {
            synchronized (series) {
                series.delivered(emission);
            }
            return;
        }
        var retryable = result instanceof DeliveryResult.Rejected rejected && rejected.isRetryable();
        if (retryable) {
            synchronized (series) {
                series.restore(emission);
            }
        }
        if (reported || !(retryable || settings.temporality() == AggregationTemporality.CUMULATIVE)) {
            losses.record(payload.itemCount(), result);
        }
    }

    private long now() {
        return ChronoUnit.NANOS.between(Instant.EPOCH, clock.instant());
    }
}
