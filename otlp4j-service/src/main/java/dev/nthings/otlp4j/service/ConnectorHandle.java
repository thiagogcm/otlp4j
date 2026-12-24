package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ConnectorFactory;
import dev.nthings.otlp4j.model.SignalData;

/// A registered connector, which ends pipelines of one signal and feeds pipelines of another or the same.
///
/// @param <I> the batches of the pipelines it ends
/// @param <O> the batches of the pipelines it feeds
public final class ConnectorHandle<I extends SignalData, O extends SignalData> extends ComponentHandle
        implements PipelineSource<O>, PipelineTarget<I> {

    private final ConnectorFactory<I, O> factory;

    ConnectorHandle(ComponentId id, GatewayBuilder owner, ConnectorFactory<I, O> factory) {
        super(new ComponentKey(ComponentKind.CONNECTOR, id), owner);
        this.factory = factory;
    }

    ConnectorFactory<I, O> factory() {
        return factory;
    }
}
