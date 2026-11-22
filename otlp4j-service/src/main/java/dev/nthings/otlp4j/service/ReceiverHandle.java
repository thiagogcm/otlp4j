package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Receiver;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;

/// A registered receiver, usable as a pipeline source.
public sealed class ReceiverHandle extends ComponentHandle implements PipelineSource permits InputHandle {

    <C extends ComponentConfig> ReceiverHandle(
            ComponentId id, GatewayBuilder owner, ReceiverFactory<C> factory, C config) {
        super(id, owner, ComponentKind.RECEIVER, factory, config);
    }

    @SuppressWarnings("unchecked")
    final Receiver create(CreateContext ctx, SignalConsumers consumers) {
        return ((ReceiverFactory<ComponentConfig>) factory()).create(ctx, config(), consumers);
    }
}
