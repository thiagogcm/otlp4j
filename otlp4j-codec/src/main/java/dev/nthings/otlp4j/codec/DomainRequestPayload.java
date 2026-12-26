package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;
import java.util.Objects;

/// A batch that replaced a received one. It is encoded once for all the exporters of a fan-out.
final class DomainRequestPayload<T extends SignalData> implements Payload<T> {

    private final RequestMapper<T, ?> mapper;
    private final T data;
    private final Lazy<EncodedRequestPayload<T>> encoded;

    DomainRequestPayload(RequestMapper<T, ?> mapper, T data) {
        this.mapper = mapper;
        this.data = Objects.requireNonNull(data, "data");
        this.encoded = new Lazy<>(() -> EncodedRequestPayload.encode(mapper, data));
    }

    @Override
    public Signal<T> signal() {
        return mapper.signal();
    }

    @Override
    public T data() {
        return data;
    }

    @Override
    public long itemCount() {
        return data.itemCount();
    }

    @Override
    public List<Attributes> resourceAttributes() {
        return signal().resourceAttributes(data);
    }

    @Override
    public Payload<T> withData(T replacement) {
        return replacement == data ? this : new DomainRequestPayload<>(mapper, replacement);
    }

    @Override
    public List<Payload<T>> splitEncoded(long maxBytes) {
        return encoded().splitEncoded(maxBytes);
    }

    EncodedRequestPayload<T> encoded() {
        return encoded.get();
    }
}
