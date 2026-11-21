package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentFactory;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;

/// A registered processor, usable in a pipeline's processor chain. Every pipeline that names the
/// handle gets its own processor instance.
public final class ProcessorHandle extends ComponentHandle {

    private final Bound<?> bound;

    <C extends ComponentConfig> ProcessorHandle(
            ComponentId id, GatewayBuilder owner, ProcessorFactory<C> factory, C config) {
        super(id, owner);
        this.bound = new Bound<>(factory, config);
    }

    <T> Processor<T> create(CreateContext ctx, SignalDescriptor<T> signal, SignalConsumer<T> next) {
        return bound.create(ctx, signal, next);
    }

    @Override
    ComponentKind kind() {
        return ComponentKind.PROCESSOR;
    }

    @Override
    ComponentFactory<?> factory() {
        return bound.factory();
    }

    private record Bound<C extends ComponentConfig>(ProcessorFactory<C> factory, C config) {
        Bound {
            requireRegistration("processor", factory, config);
        }

        <T> Processor<T> create(CreateContext ctx, SignalDescriptor<T> signal, SignalConsumer<T> next) {
            return factory.create(ctx, config, signal, next);
        }
    }
}
