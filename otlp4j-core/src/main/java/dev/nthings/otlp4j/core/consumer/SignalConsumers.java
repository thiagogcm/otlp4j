package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/// What a receiver feeds: one consumer per signal.
public final class SignalConsumers {

    private final Map<SignalDescriptor<?>, SignalConsumer<?>> bySignal;

    private SignalConsumers(Map<SignalDescriptor<?>, SignalConsumer<?>> bySignal) {
        this.bySignal = Map.copyOf(bySignal);
    }

    public static Builder builder() {
        return new Builder();
    }

    public Set<SignalDescriptor<?>> signals() {
        return bySignal.keySet();
    }

    /// The consumer of one of the [#signals()].
    ///
    /// @throws IllegalArgumentException for another signal
    @SuppressWarnings("unchecked")
    public <T> SignalConsumer<T> consumer(SignalDescriptor<T> signal) {
        var consumer = bySignal.get(signal);
        if (consumer == null) {
            throw new IllegalArgumentException("no consumer routed for signal " + signal);
        }
        return (SignalConsumer<T>) consumer;
    }

    /// Collects the consumers, each of the batch type of its signal.
    public static final class Builder {

        private final Map<SignalDescriptor<?>, SignalConsumer<?>> bySignal = new LinkedHashMap<>();

        private Builder() {}

        /// Sets the consumer of a signal, in place of one set before.
        public <T> Builder add(SignalDescriptor<T> signal, SignalConsumer<T> consumer) {
            bySignal.put(Objects.requireNonNull(signal, "signal"), Objects.requireNonNull(consumer, "consumer"));
            return this;
        }

        public SignalConsumers build() {
            return new SignalConsumers(bySignal);
        }
    }
}
