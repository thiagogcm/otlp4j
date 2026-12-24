package dev.nthings.otlp4j.service;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.validation.GraphValidationException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class PipelineTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(3);
    private static final TracesData EMPTY = new TracesData(List.of());
    private static final TracesData BATCH = TracesData.of(Resource.EMPTY, InstrumentationScope.of("test"),
            List.of(Span.builder().name("original").build()));

    @Test
    void directInputFiltersAndTransformsWithoutCodecOrListener() throws InterruptedException {
        var sink = new RecordingSink();
        var replacement = TracesData.of(Resource.EMPTY, InstrumentationScope.of("replacement"), BATCH.spans());
        try (var pipeline = Pipeline.traces().filter(batch -> batch.spanCount() > 0)
                .map(batch -> replacement).to(sink).build()) {
            assertThat(pipeline.signal()).isSameAs(TRACES);
            assertThatThrownBy(() -> pipeline.submit(BATCH)).isInstanceOf(IllegalStateException.class);
            assertThat(sink.starts.get()).isZero();
            pipeline.start();
            assertThat(pipeline.submit(EMPTY)).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(pipeline.submit(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(sink.received).containsExactly(replacement);
            assertThat(pipeline.flush(TIMEOUT).isSuccess()).isTrue();
            assertThatThrownBy(pipeline::start).isInstanceOf(IllegalStateException.class);
        }
        assertThat(sink.stops.get()).isEqualTo(1);
    }

    @Test
    void nullMappingIsAnObservableRejection() throws InterruptedException {
        var sink = new RecordingSink();
        try (var pipeline = Pipeline.traces().map(batch -> null).to(sink).build()) {
            pipeline.start();
            assertThat(pipeline.submit(BATCH)).isInstanceOf(DeliveryResult.Rejected.class);
            assertThat(sink.received).isEmpty();
        }
    }

    @Test
    void repeatedBuildsHaveIndependentLifecycleAndShutdownIsIdempotent() throws InterruptedException {
        var sink = new RecordingSink();
        var definition = Pipeline.traces().to(sink);
        var first = definition.build();
        var second = definition.build();
        first.start();
        second.start();
        first.shutdown(TIMEOUT);
        first.shutdown(TIMEOUT);
        assertThatThrownBy(() -> first.submit(BATCH)).isInstanceOf(IllegalStateException.class);
        assertThat(second.submit(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);
        first.close();
        second.close();
        assertThat(sink.stops.get()).isEqualTo(2);
    }

    @Test
    void shutdownBeforeStartClosesTheDefinition() throws InterruptedException {
        var sink = new RecordingSink();
        var pipeline = Pipeline.traces().to(sink).build();
        pipeline.close();
        assertThat(sink.starts.get()).isZero();
        assertThat(sink.stops.get()).isEqualTo(1);
        assertThatThrownBy(pipeline::start).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void flushTimeoutDoesNotCorruptPendingSubmissionAccounting() throws InterruptedException {
        var sink = new RecordingSink();
        var delivery = new CompletableFuture<DeliveryResult>();
        sink.results.add(delivery);
        try (var pipeline = Pipeline.traces().to(sink).build()) {
            pipeline.start();
            Thread.startVirtualThread(new FutureTask<>(() -> pipeline.submit(BATCH)));
            await().until(() -> sink.exports.get() == 1);
            assertThatThrownBy(() -> pipeline.flush(Duration.ofMillis(30)))
                    .isInstanceOf(RuntimeException.class);
            delivery.complete(accepted());
            assertThat(pipeline.flush(TIMEOUT).isSuccess()).isTrue();
        }
    }

    @Test
    void timedOutFlushRetainsLateLossWithoutOverlappingTheComponent() throws Exception {
        var sink = new RecordingSink();
        var late = new CompletableFuture<FlushReport>();
        sink.flushResults.add(late);
        try (var pipeline = Pipeline.traces().to(sink).build()) {
            pipeline.start();
            assertThatThrownBy(() -> pipeline.flush(Duration.ofMillis(200)))
                    .isInstanceOf(GatewayLifecycleException.class);
            assertThat(late).isNotCancelled();
            assertThatThrownBy(() -> pipeline.flush(Duration.ofMillis(30)))
                    .isInstanceOf(RuntimeException.class);
            assertThat(sink.flushes.get()).isEqualTo(1);
            late.complete(new FlushReport(2, 3, 1, new IllegalStateException("late export failure")));
            var recovered = pipeline.flush(TIMEOUT);
            assertThat(recovered.rejectedItems()).isEqualTo(2);
            assertThat(recovered.droppedItems()).isEqualTo(3);
            assertThat(recovered.failedBatches()).isEqualTo(1);
            assertThat(recovered.firstFailure()).hasMessage("late export failure");
            assertThat(pipeline.flush(TIMEOUT).isSuccess()).isTrue();
        }
    }

    @Test
    void shutdownSurfacesAnUnreportedLateFlushLoss() throws Exception {
        var sink = new RecordingSink();
        var late = new CompletableFuture<FlushReport>();
        sink.flushResults.add(late);
        var pipeline = Pipeline.traces().to(sink).build();
        pipeline.start();
        assertThatThrownBy(() -> pipeline.flush(Duration.ofMillis(200)))
                .isInstanceOf(GatewayLifecycleException.class);
        late.complete(new FlushReport(1, 0, 0, null));
        assertThatThrownBy(() -> pipeline.shutdown(TIMEOUT))
                .isInstanceOf(GatewayLifecycleException.class)
                .hasMessageContaining("losses");
        assertThat(sink.stops.get()).isEqualTo(1);
    }

    @Test
    void timedOutSynchronousStartCannotOverlapRollback() throws Exception {
        var sink = new RecordingSink();
        var entered = new CompletableFuture<Void>();
        var release = new CountDownLatch(1);
        var starting = new AtomicBoolean();
        var overlap = new AtomicBoolean();
        sink.onStart = () -> {
            starting.set(true);
            entered.complete(null);
            boolean interrupted = false;
            for (;;) {
                try {
                    release.await();
                    break;
                } catch (InterruptedException ignored) { interrupted = true; }
            }
            starting.set(false);
            if (interrupted) { Thread.currentThread().interrupt(); }
        };
        sink.onShutdown = () -> overlap.set(starting.get());
        var pipeline = Pipeline.traces().to(sink)
                .startTimeout(Duration.ofMillis(200)).shutdownTimeout(Duration.ofMillis(100)).build();
        var start = new CompletableFuture<Void>();
        Thread.ofVirtual().start(() -> {
            try { pipeline.start(); start.complete(null); }
            catch (Throwable failure) { start.completeExceptionally(failure); }
        });
        try {
            entered.get(2, TimeUnit.SECONDS);
            assertThatThrownBy(() -> start.get(2, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(GatewayLifecycleException.class);
            assertThat(sink.stops.get()).isZero();
        } finally {
            release.countDown();
        }
        sink.stopped.get(2, TimeUnit.SECONDS);
        assertThat(overlap.get()).isFalse();
        pipeline.close();
    }

    @Test
    void shutdownDeadlineDoesNotRaceAnOutstandingFlush() throws Exception {
        var sink = new RecordingSink();
        var late = new CompletableFuture<FlushReport>();
        sink.flushResults.add(late);
        var pipeline = Pipeline.traces().to(sink).build();
        pipeline.start();
        assertThatThrownBy(() -> pipeline.flush(Duration.ofMillis(200)))
                .isInstanceOf(GatewayLifecycleException.class);
        assertThatThrownBy(() -> pipeline.shutdown(Duration.ofMillis(30)))
                .isInstanceOf(RuntimeException.class);
        assertThat(sink.stops.get()).isZero();
        late.complete(FlushReport.empty());
        sink.stopped.get(2, TimeUnit.SECONDS);
        assertThat(sink.stops.get()).isEqualTo(1);
    }

    @Test
    void factoryFailureCleansPreviouslyCreatedComponentsWithoutStartingThem() {
        var sink = new RecordingSink();
        var failure = new IllegalStateException("processor construction failed");
        var broken = new ProcessorFactory<TracesData>() {
            @Override public String type() { return "broken"; }
            @Override public Processor<TracesData> create(
                    ComponentContext ctx, Signal<TracesData> signal, Downstream<TracesData> next) {
                throw failure;
            }
        };
        assertThatThrownBy(() -> Pipeline.traces().via(broken).to(sink).build()).isSameAs(failure);
        assertThat(sink.starts.get()).isZero();
        assertThat(sink.stops.get()).isEqualTo(1);
    }

    @Test
    void aPipelineWithoutAnExporterIsRefusedAndCanStillGetOne() throws InterruptedException {
        var sink = new RecordingSink();
        var definition = Pipeline.traces();

        assertThatThrownBy(definition::build)
                .isInstanceOf(GraphValidationException.class)
                .hasMessageContaining("pipeline has no exporters");

        try (var pipeline = definition.to(sink).build()) {
            pipeline.start();
            assertThat(pipeline.submit(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);
        }
        assertThat(sink.exports.get()).isEqualTo(1);
    }

    private static DeliveryResult accepted() {
        return DeliveryResult.accepted();
    }

    private static final class RecordingSink implements ExporterFactory {
        private final List<Object> received = new CopyOnWriteArrayList<>();
        private final List<CompletableFuture<DeliveryResult>> results = new CopyOnWriteArrayList<>();
        private final AtomicInteger starts = new AtomicInteger();
        private final AtomicInteger stops = new AtomicInteger();
        private final AtomicInteger exports = new AtomicInteger();
        private final AtomicInteger flushes = new AtomicInteger();
        private final List<CompletableFuture<FlushReport>> flushResults = new CopyOnWriteArrayList<>();
        private final CompletableFuture<Void> stopped = new CompletableFuture<>();
        private Runnable onStart = () -> {};
        private Runnable onShutdown = () -> {};
        @Override public String type() { return "sink"; }
        @Override public <T extends SignalData> Exporter<T> create(ComponentContext context, Signal<T> signal) {
            return new Exporter<>() {
                @Override public DeliveryResult consume(ConsumeContext ctx, Payload<T> payload) throws InterruptedException {
                    received.add(payload.data());
                    var index = exports.getAndIncrement();
                    return index < results.size() ? results.get(index).join() : accepted();
                }
                @Override public void start() {
                    starts.incrementAndGet();
                    onStart.run();
                }
                @Override public FlushReport flush(TimeBudget budget) {
                    var index = flushes.getAndIncrement();
                    return index < flushResults.size() ? flushResults.get(index).join() : FlushReport.empty();
                }
                @Override public void shutdown(TimeBudget budget) {
                    onShutdown.run();
                    stops.incrementAndGet();
                    stopped.complete(null);
                }
            };
        }
    }
}
