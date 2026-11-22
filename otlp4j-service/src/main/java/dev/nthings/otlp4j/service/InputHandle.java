package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.service.internal.ApplicationInput;

/// A registered application input: a receiver the application submits to inside the JVM. Resolve it
/// to a typed input through [GatewayRuntime#input].
///
/// @param <T> the domain batch type
public final class InputHandle<T> extends ReceiverHandle {

    private final SignalDescriptor<T> signal;

    InputHandle(ComponentId id, GatewayBuilder owner, SignalDescriptor<T> signal) {
        super(id, owner, new ApplicationInput.Factory<>(signal, owner.inputOwner()), ComponentConfig.NONE);
        this.signal = signal;
    }

    /// The signal this input accepts.
    ///
    /// @return the signal descriptor
    public SignalDescriptor<T> signal() {
        return signal;
    }
}
