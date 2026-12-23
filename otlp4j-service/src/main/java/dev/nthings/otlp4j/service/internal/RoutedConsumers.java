package dev.nthings.otlp4j.service.internal;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Map;
import java.util.Set;

/// The consumers a receiver feeds, by signal.
///
/// @param bySignal the consumers, each of the payload type of its key
public record RoutedConsumers(Map<SignalDescriptor<?>, SignalConsumer<?>> bySignal) implements SignalConsumers {

    /// Copies the map.
    public RoutedConsumers {
        bySignal = Map.copyOf(bySignal);
    }

    @Override
    public Set<SignalDescriptor<?>> signals() {
        return bySignal.keySet();
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> SignalConsumer<T> consumer(SignalDescriptor<T> signal) {
        var consumer = bySignal.get(signal);
        if (consumer == null) {
            throw new IllegalArgumentException("no consumer routed for signal " + signal);
        }
        return (SignalConsumer<T>) consumer;
    }
}
