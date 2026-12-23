package dev.nthings.otlp4j.core.signal;

import dev.nthings.otlp4j.model.Attributes;
import java.util.List;
import java.util.Objects;

record DomainPayload<T>(SignalDescriptor<T> signal, T data) implements Payload<T> {

    DomainPayload {
        Objects.requireNonNull(signal, "signal");
        Objects.requireNonNull(data, "data");
    }

    @Override
    public long itemCount() {
        return signal.itemCount(data);
    }

    @Override
    public List<Attributes> resourceAttributes() {
        return signal.resourceAttributes(data);
    }

    @Override
    public Payload<T> withData(T replacement) {
        return replacement == data ? this : new DomainPayload<>(signal, replacement);
    }

    /// Leaves the telemetry out, which may be large and may be sensitive.
    @Override
    public String toString() {
        return "Payload(" + signal + ", items=" + itemCount() + ")";
    }
}
