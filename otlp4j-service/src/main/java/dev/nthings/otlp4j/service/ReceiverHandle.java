package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.model.SignalData;

/// A registered receiver, which can feed pipelines of any signal it supports. [Gateway#port] tells where it listens.
public final class ReceiverHandle extends ComponentHandle implements PipelineSource<SignalData> {

    private final ReceiverFactory factory;

    ReceiverHandle(ComponentId id, GatewayBuilder owner, ReceiverFactory factory) {
        super(new ComponentKey(ComponentKind.RECEIVER, id), owner);
        this.factory = factory;
    }

    ReceiverFactory factory() {
        return factory;
    }
}
