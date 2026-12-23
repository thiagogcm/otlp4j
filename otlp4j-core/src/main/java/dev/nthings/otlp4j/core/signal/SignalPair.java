package dev.nthings.otlp4j.core.signal;

import java.util.Objects;

/// The signal a connector consumes and the one it emits.
///
/// @param from the consumed signal
/// @param to   the emitted signal
public record SignalPair<I, O>(SignalDescriptor<I> from, SignalDescriptor<O> to) {

    /// Rejects nulls.
    public SignalPair {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
    }

    @Override
    public String toString() {
        return from + "->" + to;
    }
}
