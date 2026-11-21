package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentFactory;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.ConnectorFactory;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.signal.SignalPair;
import java.util.Set;

/// A registered connector: a pipeline target in the signal it consumes and a pipeline source in the
/// signal it emits.
public final class ConnectorHandle extends ComponentHandle implements PipelineSource, PipelineTarget {

    private final Bound<?> bound;

    <C extends ComponentConfig> ConnectorHandle(
            ComponentId id, GatewayBuilder owner, ConnectorFactory<C> factory, C config) {
        super(id, owner);
        this.bound = new Bound<>(factory, config);
    }

    Set<SignalPair<?, ?>> supportedPairs() {
        return bound.factory().supportedPairs();
    }

    <I, O> Connector<I> create(CreateContext ctx, SignalPair<I, O> pair, SignalConsumer<O> next) {
        return bound.create(ctx, pair, next);
    }

    @Override
    ComponentKind kind() {
        return ComponentKind.CONNECTOR;
    }

    @Override
    ComponentFactory<?> factory() {
        return bound.factory();
    }

    private record Bound<C extends ComponentConfig>(ConnectorFactory<C> factory, C config) {
        Bound {
            requireRegistration("connector", factory, config);
        }

        <I, O> Connector<I> create(CreateContext ctx, SignalPair<I, O> pair, SignalConsumer<O> next) {
            return factory.create(ctx, config, pair, next);
        }
    }
}
