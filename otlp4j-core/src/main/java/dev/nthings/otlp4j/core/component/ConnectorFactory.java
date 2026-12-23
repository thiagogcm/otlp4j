package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.signal.SignalPair;
import java.util.Set;

/// Creates connectors.
///
/// @param <C> the configuration type
public interface ConnectorFactory<C extends ComponentConfig> extends ComponentFactory<C> {

    /// The signal pairs its connectors can bridge. A gateway that asks for another does not build.
    Set<SignalPair<?, ?>> supportedPairs();

    /// Creates a connector for one of the [#supportedPairs()].
    ///
    /// @param next receives what the connector emits
    <I, O> Connector<I> create(CreateContext ctx, C config, SignalPair<I, O> pair, SignalConsumer<O> next);
}
