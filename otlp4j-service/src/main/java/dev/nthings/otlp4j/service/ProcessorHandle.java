package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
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

    <C extends ComponentConfig> ProcessorHandle(
            ComponentId id, GatewayBuilder owner, ProcessorFactory<C> factory, C config) {
        super(id, owner, ComponentKind.PROCESSOR, factory, config);
    }

    @SuppressWarnings("unchecked")
    <T> Processor<T> create(CreateContext ctx, SignalDescriptor<T> signal, SignalConsumer<T> next) {
        return ((ProcessorFactory<ComponentConfig>) factory()).create(ctx, config(), signal, next);
    }
}
