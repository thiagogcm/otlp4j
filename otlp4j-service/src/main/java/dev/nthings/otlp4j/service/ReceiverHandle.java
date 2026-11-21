package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentFactory;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Receiver;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;

/// A registered receiver, usable as a pipeline source.
public sealed class ReceiverHandle extends ComponentHandle implements PipelineSource permits InputHandle {

    private final Bound<?> bound;

    <C extends ComponentConfig> ReceiverHandle(
            ComponentId id, GatewayBuilder owner, ReceiverFactory<C> factory, C config) {
        super(id, owner);
        this.bound = new Bound<>(factory, config);
    }

    final Receiver create(CreateContext ctx, SignalConsumers consumers) {
        return bound.create(ctx, consumers);
    }

    @Override
    final ComponentKind kind() {
        return ComponentKind.RECEIVER;
    }

    @Override
    final ComponentFactory<?> factory() {
        return bound.factory();
    }

    private record Bound<C extends ComponentConfig>(ReceiverFactory<C> factory, C config) {
        Bound {
            requireRegistration("receiver", factory, config);
        }

        Receiver create(CreateContext ctx, SignalConsumers consumers) {
            return factory.create(ctx, config, consumers);
        }
    }
}
