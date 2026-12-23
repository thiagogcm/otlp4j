package dev.nthings.otlp4j.components.memory;

import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;

/// The factory for the built-in memory limiter, type `memory_limiter`. It refuses payloads retryably, with
/// a hint of how long to wait, while the application retains more heap than its limit. The receiver passes
/// both on to the client.
public final class MemoryLimiterProcessorFactory implements ProcessorFactory<MemoryLimiterConfig> {

    /// The component type name.
    public static final String TYPE = "memory_limiter";

    /// Creates a memory limiter factory.
    public MemoryLimiterProcessorFactory() {}

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public MemoryLimiterConfig defaultConfig() {
        return MemoryLimiterConfig.defaults();
    }

    @Override
    public <T> Processor<T> create(
            CreateContext ctx, MemoryLimiterConfig config, SignalDescriptor<T> signal, SignalConsumer<T> next) {
        return new MemoryLimiterProcessor<>(ctx.id(), signal, config, HeapGauge.retainedBytes(), next);
    }
}
