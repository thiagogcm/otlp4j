package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.signal.SignalPair;
import java.util.Set;

/// A factory for connectors. It declares the signal pairs it supports, which the gateway validates
/// before any component is created, and creates one connector bound to a chosen pair, emitting into
/// the receiving pipelines' head consumer.
///
/// @param <C> the typed configuration this factory accepts
public interface ConnectorFactory<C extends ComponentConfig> extends ComponentFactory<C> {

    /// The signal pairs this connector supports, each an input-to-output pairing.
    ///
    /// @return the supported pairs
    Set<SignalPair<?, ?>> supportedPairs();

    /// Creates one connector for `pair` that emits into `next`. The gateway calls this only with a
    /// pair from [#supportedPairs()].
    ///
    /// @param ctx    the create context (identity and base context)
    /// @param config the connector configuration
    /// @param pair   the signal pair this connector bridges
    /// @param next   the receiving pipeline head this connector emits into
    /// @param <I>    the domain batch type the connector consumes
    /// @param <O>    the domain batch type the connector emits
    /// @return the connector
    <I, O> Connector<I> create(CreateContext ctx, C config, SignalPair<I, O> pair, SignalConsumer<O> next);
}
