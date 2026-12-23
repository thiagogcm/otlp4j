package dev.nthings.otlp4j.components.connector;

import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.FlushContext;
import dev.nthings.otlp4j.core.component.ShutdownContext;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.LossLedger;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Metric.AggregationTemporality;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Aggregates the spans it consumes and emits their metrics every interval, on a flush, and at shutdown.
///
/// Spans are acknowledged once they are aggregated, so the outcome of an emission cannot reach their
/// sender. It is logged, and what it lost is part of the next flush report or fails the shutdown. A
/// cumulative emission that fails loses nothing while the connector runs, because the next one covers
/// it. A delta emission that fails retryably is merged into the next one.
///
/// Emissions run one at a time on a thread of their own, so points of one series arrive in order.
final class SpanMetricsConnector implements Connector<TracesData> {

    private static final Logger log = LoggerFactory.getLogger(SpanMetricsConnector.class);

    private static final List<String> SERVICE = List.of(SeriesKey.SERVICE_NAMESPACE, SeriesKey.SERVICE_NAME);

    private final Provenance provenance;
    private final SpanMetricsConnectorConfig config;
    private final long[] boundsNanos;
    private final SignalConsumer<MetricsData> next;
    private final Clock clock;
    private final ScheduledExecutorService emitter;
    private final LossLedger losses = new LossLedger();

    // The monitor of the series guards both fields.
    private final SeriesTable series;
    private boolean closed;

    private @Nullable CompletionStage<Void> shutdown;

    SpanMetricsConnector(CreateContext ctx, SpanMetricsConnectorConfig config, SignalConsumer<MetricsData> next) {
        this.provenance = new Provenance(ctx.id(), ComponentKind.CONNECTOR, SignalDescriptor.TRACES);
        this.config = config;
        this.boundsNanos = config.durationBounds().stream().mapToLong(Duration::toNanos).toArray();
        this.next = SignalConsumer.guarded(next, provenance);
        this.clock = ctx.base().clock();
        this.series = new SeriesTable(config, UUID.randomUUID().toString(), now());
        this.emitter = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().name("span-metrics-" + ctx.id()).factory());
    }

    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<TracesData> data) {
        var arrived = aggregate(data.data());
        synchronized (series) {
            if (closed) {
                return CompletableFuture.completedFuture(
                        DeliveryResult.shuttingDown("span metrics connector is shutting down", provenance));
            }
            series.add(arrived, now());
        }
        return DeliveryResult.acceptedStage(provenance);
    }

    private Map<SeriesKey, Durations> aggregate(TracesData traces) {
        var durations = new HashMap<SeriesKey, Durations>();
        for (var group : traces.resourceSpans()) {
            var resource = group.resource().attributes();
            var service = select(SERVICE, resource, Attributes.empty());
            for (var scope : group.scopeSpans()) {
                for (var span : scope.spans()) {
                    var key = new SeriesKey.Operation(service, span.name(), span.kind(), span.status().code(),
                            select(config.dimensions(), span.attributes(), resource));
                    // A clock that was set back during the span can put its end before its start.
                    var nanos = Math.max(0, span.endEpochNanos() - span.startEpochNanos());
                    durations.computeIfAbsent(key, ignored -> new Durations(boundsNanos)).record(nanos);
                }
            }
        }
        return durations;
    }

    /// The attributes named `keys`, each from `first` or else from `second`.
    private static Attributes select(List<String> keys, Attributes first, Attributes second) {
        if (keys.isEmpty()) {
            return Attributes.empty();
        }
        var selected = Attributes.builder();
        for (var key : keys) {
            var value = first.contains(key) ? first.get(key) : second.get(key);
            if (value != null) {
                selected.put(key, value);
            }
        }
        return selected.build();
    }

    @Override
    public CompletionStage<Void> start() {
        var interval = TimeUnit.NANOSECONDS.convert(config.interval());
        emitter.scheduleWithFixedDelay(this::emitPeriodically, interval, interval, TimeUnit.NANOSECONDS);
        return CompletableFuture.completedFuture(null);
    }

    private void emitPeriodically() {
        try {
            emit(ConsumeContext.defaults(), false);
        } catch (Throwable failure) {
            // Escaping would end the periodic emission without a trace.
            log.error("Span metrics connector {} failed to emit", provenance.componentId(), failure);
        }
    }

    /// Emits what has been aggregated and reports whether it was delivered, together with earlier losses.
    @Override
    public CompletionStage<FlushReport> flush(FlushContext context) {
        return CompletableFuture.supplyAsync(() -> {
            emit(within(context.deadline()), true);
            return losses.take();
        }, emitter);
    }

    /// Refuses further spans and emits the last window, even when an earlier emission outlasts the deadline.
    @Override
    public synchronized CompletionStage<Void> shutdown(ShutdownContext context) {
        if (shutdown == null) {
            // The timeout ends only the copy. Ending the task's own future would skip a task that is still
            // waiting for an earlier emission.
            shutdown = CompletableFuture.runAsync(() -> stop(context.deadline()), emitter)
                    .copy()
                    .orTimeout(TimeUnit.NANOSECONDS.convert(context.deadline()), TimeUnit.NANOSECONDS);
            // Ends the periodic emission. The last one, already submitted, still runs.
            emitter.shutdown();
        }
        return shutdown;
    }

    private void stop(Duration budget) {
        synchronized (series) {
            closed = true;
        }
        emit(within(budget), true);
        var lost = losses.take();
        if (!lost.isSuccess()) {
            throw new IllegalStateException("span metrics were lost: " + lost, lost.firstFailure());
        }
    }

    /// Delivers the metrics of the current window and starts the next one.
    ///
    /// @param reported whether the caller reports the outcome, so that it is recorded even when the next
    ///                 emission can make up for it
    private void emit(ConsumeContext context, boolean reported) {
        SeriesTable.Emission emission;
        synchronized (series) {
            emission = series.emit(now());
        }
        var payload = emission.payload();
        if (payload.itemCount() == 0) {
            return;
        }
        var result = next.consume(context, payload).toCompletableFuture().join();
        if (!(result instanceof DeliveryResult.Accepted)) {
            log.warn("Span metrics connector {} emitted {} metric points, with the result {}",
                    provenance.componentId(), payload.itemCount(), result);
        }
        // A partial success without rejected items is a warning about points that were all accepted.
        if (result instanceof DeliveryResult.Accepted
                || result instanceof DeliveryResult.Partial partial && partial.rejectedItems() == 0) {
            synchronized (series) {
                series.delivered(emission);
            }
            return;
        }
        var retryable = result instanceof DeliveryResult.Rejected rejected
                && rejected.disposition() == Disposition.RETRYABLE;
        if (retryable) {
            synchronized (series) {
                series.restore(emission);
            }
        }
        if (reported || !(retryable || config.temporality() == AggregationTemporality.CUMULATIVE)) {
            losses.record(payload.itemCount(), result);
        }
    }

    private static ConsumeContext within(Duration budget) {
        return ConsumeContext.of(ClientMetadata.empty(), Deadline.after(budget, Clock.systemUTC()));
    }

    private long now() {
        return ChronoUnit.NANOS.between(Instant.EPOCH, clock.instant());
    }
}
