package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.service.internal.ApplicationInput;

/// A registered application input. [GatewayRuntime#input] returns the input itself.
public final class InputHandle<T> extends ReceiverHandle {

    private final SignalDescriptor<T> signal;

    InputHandle(ComponentId id, GatewayBuilder owner, SignalDescriptor<T> signal) {
        super(id, owner, new ApplicationInput.Factory<>(signal, owner.inputOwner()), ComponentConfig.NONE);
        this.signal = signal;
    }

    public SignalDescriptor<T> signal() {
        return signal;
    }
}
