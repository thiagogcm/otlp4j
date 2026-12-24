package dev.nthings.otlp4j.components.support;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/// A payload that records whether its domain batch was asked for.
public final class MaterialisationTrackingPayload<T extends SignalData> implements Payload<T> {

    private final Payload<T> delegate;
    private final AtomicBoolean dataRequested = new AtomicBoolean();

    public MaterialisationTrackingPayload(Payload<T> delegate) {
        this.delegate = delegate;
    }

    public boolean domainRequested() {
        return dataRequested.get();
    }

    @Override
    public Signal<T> signal() {
        return delegate.signal();
    }

    @Override
    public T data() {
        dataRequested.set(true);
        return delegate.data();
    }

    @Override
    public long itemCount() {
        return delegate.itemCount();
    }

    @Override
    public List<Attributes> resourceAttributes() {
        return delegate.resourceAttributes();
    }

    @Override
    public Payload<T> withData(T replacement) {
        return new MaterialisationTrackingPayload<>(delegate.withData(replacement));
    }
}
