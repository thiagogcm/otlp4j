package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;
import java.util.Objects;

/// A batch that replaced a received one. It is encoded once for all the exporters of a fan-out.
final class DomainRequestPayload<T extends SignalData> implements Payload<T> {

    private final RequestCodec<T> codec;
    private final T data;
    private final Lazy<EncodedRequestPayload<T>> encoded;

    DomainRequestPayload(RequestCodec<T> codec, T data) {
        this.codec = codec;
        this.data = Objects.requireNonNull(data, "data");
        this.encoded = new Lazy<>(() -> EncodedRequestPayload.encode(codec, data));
    }

    @Override
    public Signal<T> signal() {
        return codec.signal();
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
        return replacement == data ? this : new DomainRequestPayload<>(codec, replacement);
    }

    @Override
    public List<Payload<T>> splitEncoded(long maxBytes) {
        return encoded().splitEncoded(maxBytes);
    }

    EncodedRequestPayload<T> encoded() {
        return encoded.get();
    }
}
