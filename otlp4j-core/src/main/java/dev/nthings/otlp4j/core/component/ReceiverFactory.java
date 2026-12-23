package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumers;

/// Creates receivers.
///
/// @param <C> the configuration type
public interface ReceiverFactory<C extends ComponentConfig> extends ComponentFactory<C> {

    /// Creates one receiver for all the signals it serves, so that they can share a port.
    ///
    /// @param consumers what the receiver feeds, by signal
    Receiver create(CreateContext ctx, C config, SignalConsumers consumers);
}
