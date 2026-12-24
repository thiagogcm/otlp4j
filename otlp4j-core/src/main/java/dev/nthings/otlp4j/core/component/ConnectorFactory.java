package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;

/// Creates connectors.
///
/// @param <I> the batch type its connectors consume
/// @param <O> the batch type they emit
public interface ConnectorFactory<I extends SignalData, O extends SignalData> extends ComponentFactory {

    /// The signal of the pipelines a connector ends.
    Signal<I> from();

    /// The signal of the pipelines it feeds.
    Signal<O> to();

    /// Creates a connector.
    ///
    /// @param next receives what the connector emits
    Connector<I> create(ComponentContext ctx, Downstream<O> next);
}
