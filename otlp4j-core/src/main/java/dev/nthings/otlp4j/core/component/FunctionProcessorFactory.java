package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Objects;

/// The factory behind [ProcessorFactory#map] and [ProcessorFactory#filter].
///
/// @param type   the component type
/// @param signal the one signal the function works on
/// @param step   makes the processor
record FunctionProcessorFactory<M>(String type, SignalDescriptor<M> signal, Step<M> step)
        implements ProcessorFactory<ComponentConfig.None>, SignalSupport {

    @FunctionalInterface
    interface Step<M> {
        Processor<M> before(SignalConsumer<M> next, Provenance provenance);
    }

    FunctionProcessorFactory {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(signal, "signal");
    }

    @Override
    public ComponentConfig.None defaultConfig() {
        return ComponentConfig.NONE;
    }

    @Override
    public boolean supportsSignal(SignalDescriptor<?> requestedSignal) {
        return signal == requestedSignal;
    }

    @Override
    public <T> Processor<T> create(
            CreateContext ctx, ComponentConfig.None config, SignalDescriptor<T> requested, SignalConsumer<T> next) {
        if (!supportsSignal(requested)) {
            throw new IllegalArgumentException(
                    "processor " + type + " operates on " + signal + " but was created for " + requested);
        }
        // The signals are the same, and so are their batch types.
        @SuppressWarnings("unchecked")
        var typed = (Step<T>) step;
        return typed.before(next, new Provenance(ctx.id(), ComponentKind.PROCESSOR, requested));
    }
}
