package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.ConnectorFactory;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.signal.SignalPair;
import java.util.Set;

/// A registered connector: a pipeline target in the signal it consumes and a pipeline source in the
/// signal it emits.
public final class ConnectorHandle extends ComponentHandle implements PipelineSource, PipelineTarget {

    <C extends ComponentConfig> ConnectorHandle(
            ComponentId id, GatewayBuilder owner, ConnectorFactory<C> factory, C config) {
        super(id, owner, ComponentKind.CONNECTOR, factory, config);
    }

    Set<SignalPair<?, ?>> supportedPairs() {
        return ((ConnectorFactory<?>) factory()).supportedPairs();
    }

    @SuppressWarnings("unchecked")
    <I, O> Connector<I> create(CreateContext ctx, SignalPair<I, O> pair, SignalConsumer<O> next) {
        return ((ConnectorFactory<ComponentConfig>) factory()).create(ctx, config(), pair, next);
    }
}
