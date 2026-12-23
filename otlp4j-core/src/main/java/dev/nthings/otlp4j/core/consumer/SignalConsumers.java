package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Set;

/// What a receiver feeds: one consumer per signal.
public interface SignalConsumers {

    Set<SignalDescriptor<?>> signals();

    /// The consumer of one of the [#signals()].
    ///
    /// @throws IllegalArgumentException for another signal
    <T> SignalConsumer<T> consumer(SignalDescriptor<T> signal);
}
