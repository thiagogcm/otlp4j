package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.signal.Signal;

/// Creates receivers.
public interface ReceiverFactory extends ComponentFactory {

    /// Whether its receivers can feed pipelines of `signal`. A gateway that needs a signal the factory does not
    /// support does not build.
    default boolean supports(Signal<?> signal) {
        return true;
    }

    /// Creates one receiver for all the signals it serves, so that they can share a port.
    ///
    /// @param consumers what the receiver feeds, by signal
    Receiver create(ComponentContext ctx, SignalConsumers consumers);
}
