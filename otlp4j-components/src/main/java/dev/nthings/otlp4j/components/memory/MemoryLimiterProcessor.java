package dev.nthings.otlp4j.components.memory;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.SignalData;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/// Refuses payloads retryably while the memory in use is at the limit, and forwards them unchanged
/// otherwise. The memory is measured on a timer, so that a payload costs one volatile read.
final class MemoryLimiterProcessor<T extends SignalData> implements Processor<T> {

    private static final Logger log = LoggerFactory.getLogger(MemoryLimiterProcessor.class);

    private final ComponentId id;
    private final Signal<T> signal;
    private final MemoryLimiter settings;
    private final LongSupplier usedBytes;
    private final Downstream<T> next;
    private final ScheduledExecutorService timer;

    private final GatewayMetrics.LongCounter refused;

    private volatile boolean exceeded;
    private volatile boolean closed;

    MemoryLimiterProcessor(ComponentContext ctx, Signal<T> signal, MemoryLimiter settings,
            LongSupplier usedBytes, Downstream<T> next) {
        this.id = ctx.id();
        this.signal = signal;
        this.settings = settings;
        this.usedBytes = usedBytes;
        this.next = next;
        this.refused = ctx.metrics().counter("otlp4j.processor.refused.items", "{item}",
                "items a processor refused to its sender", GatewayMetrics.attributes(id, signal));
        this.timer = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("memory-limiter-" + id).factory());
    }

    @Override
    public void start() {
        measure();
        var interval = TimeUnit.NANOSECONDS.convert(settings.checkInterval());
        timer.scheduleAtFixedRate(this::measurePeriodically, interval, interval, TimeUnit.NANOSECONDS);
    }

    private void measurePeriodically() {
        try {
            measure();
        } catch (Throwable failure) {
            // Escaping would end the timer without a trace, and the limiter would keep its last answer for good.
            log.error("memory limiter {} failed to measure the heap", id, failure);
        }
    }

    void measure() {
        var used = usedBytes.getAsLong();
        var exceeds = used >= settings.limitBytes();
        if (exceeds != exceeded) {
            log.atLevel(exceeds ? Level.WARN : Level.INFO).log(
                    "memory limiter {} {} {}: {} bytes in use, of at most {}",
                    id, exceeds ? "refuses" : "accepts again", signal, used, settings.limitBytes());
        }
        exceeded = exceeds;
    }

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> data) throws InterruptedException {
        if (closed) {
            return DeliveryResult.shuttingDown("memory limiter is shutting down");
        }
        if (exceeded) {
            refused.add(data.itemCount());
            return DeliveryResult.throttled(settings.retryAfter(), "memory limit exceeded");
        }
        return next.consume(context, data);
    }

    @Override
    public boolean answersAtOnce() {
        return next.answersAtOnce();
    }

    @Override
    public void shutdown(TimeBudget budget) {
        closed = true;
        timer.shutdownNow();
    }
}
