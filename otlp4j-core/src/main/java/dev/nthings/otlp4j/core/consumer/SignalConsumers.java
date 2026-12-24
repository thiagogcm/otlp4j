package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/// What a receiver feeds: one consumer for each signal. It is immutable.
///
/// ```java
/// var consumers = SignalConsumers.of(Signal.TRACES, this::store).with(Signal.LOGS, this::index);
/// ```
public final class SignalConsumers {

    private static final SignalConsumers NONE = new SignalConsumers(Map.of());

    private final Map<Signal<?>, Downstream<?>> bySignal;

    private SignalConsumers(Map<Signal<?>, Downstream<?>> bySignal) {
        this.bySignal = Map.copyOf(bySignal);
    }

    /// No consumers yet.
    public static SignalConsumers none() {
        return NONE;
    }

    /// A single consumer.
    public static <T extends SignalData> SignalConsumers of(Signal<T> signal, SignalConsumer<T> consumer) {
        return NONE.with(signal, consumer);
    }

    /// These consumers and that of `signal`, which takes the place of one it had before.
    public <T extends SignalData> SignalConsumers with(Signal<T> signal, SignalConsumer<T> consumer) {
        Objects.requireNonNull(signal, "signal");
        var extended = new HashMap<>(bySignal);
        extended.put(signal, Downstream.of(consumer, "the consumer of " + signal));
        return new SignalConsumers(extended);
    }

    public Set<Signal<?>> signals() {
        return bySignal.keySet();
    }

    /// The consumer of one of the [#signals()].
    ///
    /// @throws IllegalArgumentException for another signal
    @SuppressWarnings("unchecked")
    public <T extends SignalData> Downstream<T> consumer(Signal<T> signal) {
        var consumer = bySignal.get(signal);
        if (consumer == null) {
            throw new IllegalArgumentException("nothing consumes " + signal);
        }
        return (Downstream<T>) consumer;
    }
}
