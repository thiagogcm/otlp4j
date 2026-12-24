package dev.nthings.otlp4j.components.memory;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.time.Duration;

/// A processor that refuses payloads while the application retains more heap than a limit, type `memory_limiter`. The
/// refusal is retryable and says how long to wait, and a receiver passes both on to the client.
///
/// ```java
/// gateway.traces().from(in).via(MemoryLimiter.defaults()).to(out);
/// ```
///
/// The limit is compared with the heap that survived the last garbage collection, which the JVM refreshes only when it
/// collects. Set it as a share of the maximum heap: the JVM may fill a large heap well past a small limit before it
/// collects, so such a limit is noticed late and stays exceeded until a later collection.
///
/// @param limitBytes    the retained heap from which payloads are refused, positive
/// @param checkInterval how often the heap is measured, positive
/// @param retryAfter    the wait to ask of a refused client, positive
public record MemoryLimiter(long limitBytes, Duration checkInterval, Duration retryAfter)
        implements ProcessorFactory<SignalData> {

    /// @throws IllegalArgumentException when a value is not positive
    public MemoryLimiter {
        if (limitBytes <= 0) {
            throw new IllegalArgumentException("limitBytes must be positive, got " + limitBytes);
        }
        if (!checkInterval.isPositive()) {
            throw new IllegalArgumentException("checkInterval must be positive, got " + checkInterval);
        }
        if (!retryAfter.isPositive()) {
            throw new IllegalArgumentException("retryAfter must be positive, got " + retryAfter);
        }
    }

    /// Checks every second against 80% of the JVM's maximum heap, and asks for a wait of one second.
    public static MemoryLimiter defaults() {
        return new MemoryLimiter(
                Runtime.getRuntime().maxMemory() / 5 * 4, Duration.ofSeconds(1), Duration.ofSeconds(1));
    }

    public MemoryLimiter withLimitBytes(long bytes) {
        return new MemoryLimiter(bytes, checkInterval, retryAfter);
    }

    public MemoryLimiter withCheckInterval(Duration interval) {
        return new MemoryLimiter(limitBytes, interval, retryAfter);
    }

    public MemoryLimiter withRetryAfter(Duration wait) {
        return new MemoryLimiter(limitBytes, checkInterval, wait);
    }

    @Override
    public String type() {
        return "memory_limiter";
    }

    @Override
    public Processor<SignalData> create(
            ComponentContext ctx, Signal<SignalData> signal, Downstream<SignalData> next) {
        return new MemoryLimiterProcessor<>(ctx, signal, this, HeapGauge.retainedBytes(), next);
    }
}
