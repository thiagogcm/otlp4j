package dev.nthings.otlp4j.components.memory;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/// Refuses payloads retryably while the memory in use is at the limit, and forwards them unchanged
/// otherwise. The memory is measured on a timer, so that a payload costs one volatile read.
final class MemoryLimiterProcessor<T> implements Processor<T> {

    private final Provenance provenance;
    private final MemoryLimiterConfig config;
    private final LongSupplier usedBytes;
    private final SignalConsumer<T> next;
    private final ScheduledExecutorService timer;

    private volatile boolean exceeded;
    private volatile boolean closed;

    MemoryLimiterProcessor(ComponentId id, SignalDescriptor<T> signal, MemoryLimiterConfig config,
            LongSupplier usedBytes, SignalConsumer<T> next) {
        this.provenance = new Provenance(id, ComponentKind.PROCESSOR, signal);
        this.config = config;
        this.usedBytes = usedBytes;
        this.next = next;
        this.timer = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("memory-limiter-" + id).factory());
    }

    @Override
    public void start() {
        measure();
        var interval = TimeUnit.NANOSECONDS.convert(config.checkInterval());
        timer.scheduleAtFixedRate(this::measure, interval, interval, TimeUnit.NANOSECONDS);
    }

    void measure() {
        exceeded = usedBytes.getAsLong() >= config.limitBytes();
    }

    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
        if (closed) {
            return CompletableFuture.completedFuture(
                    DeliveryResult.shuttingDown("memory limiter is shutting down", provenance));
        }
        if (exceeded) {
            return CompletableFuture.completedFuture(
                    DeliveryResult.throttled(config.retryAfter(), "memory limit exceeded", provenance));
        }
        return next.consume(context, data);
    }

    @Override
    public void shutdown(TimeBudget budget) {
        closed = true;
        timer.shutdownNow();
    }
}
