package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;

/// A registered application input, which can feed pipelines of its signal. [Gateway#input] returns the input itself.
public final class InputHandle<T extends SignalData> extends ComponentHandle implements PipelineSource<T> {

    private final Signal<T> signal;

    InputHandle(ComponentId id, GatewayBuilder owner, Signal<T> signal) {
        super(new ComponentKey(ComponentKind.RECEIVER, id), owner);
        this.signal = signal;
    }

    /// The signal of the pipelines it feeds.
    public Signal<T> signal() {
        return signal;
    }
}
