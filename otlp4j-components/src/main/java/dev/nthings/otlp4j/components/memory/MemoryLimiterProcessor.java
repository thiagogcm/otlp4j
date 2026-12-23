package dev.nthings.otlp4j.components.memory;

import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/// Refuses payloads retryably while the memory in use is at the limit, and forwards them unchanged
/// otherwise. The memory is measured on a timer, so that a payload costs one volatile read.
final class MemoryLimiterProcessor<T> implements Processor<T> {

    private static final Logger log = LoggerFactory.getLogger(MemoryLimiterProcessor.class);

    private final Provenance provenance;
    private final MemoryLimiterConfig config;
    private final LongSupplier usedBytes;
    private final SignalConsumer<T> next;
    private final ScheduledExecutorService timer;

    private final GatewayMetrics.LongCounter refused;

    private volatile boolean exceeded;
    private volatile boolean closed;

    MemoryLimiterProcessor(CreateContext ctx, SignalDescriptor<T> signal, MemoryLimiterConfig config,
            LongSupplier usedBytes, SignalConsumer<T> next) {
        var id = ctx.id();
        this.provenance = new Provenance(id, ComponentKind.PROCESSOR, signal);
        this.config = config;
        this.usedBytes = usedBytes;
        this.next = next;
        this.refused = ctx.base().metrics().counter("otlp4j.processor.refused.items", "{item}",
                "items a processor refused to its sender", GatewayMetrics.attributes(id, signal));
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
        var used = usedBytes.getAsLong();
        var exceeds = used >= config.limitBytes();
        if (exceeds != exceeded) {
            log.atLevel(exceeds ? Level.WARN : Level.INFO).log(
                    "memory limiter {} {} {}: {} bytes in use, of at most {}",
                    provenance.componentId(), exceeds ? "refuses" : "accepts again", provenance.signal(), used,
                    config.limitBytes());
        }
        exceeded = exceeds;
    }

    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
        if (closed) {
            return CompletableFuture.completedFuture(
                    DeliveryResult.shuttingDown("memory limiter is shutting down", provenance));
        }
        if (exceeded) {
            refused.add(data.itemCount());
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
