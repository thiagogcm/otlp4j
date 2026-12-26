package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;
import java.util.Objects;

/// A received request, as the bytes that arrived. It becomes a batch only when a component asks for [#data()], so that
/// a gateway that only forwards telemetry does not pay for decoding it. All components then share the batch.
final class ReceivedRequestPayload<T extends SignalData> implements Payload<T> {

    private final EncodedRequestPayload<T> encoded;
    private final RequestMapper<T, ?> mapper;
    private final Lazy<T> data;
    private final Lazy<List<Attributes>> resourceAttributes;

    /// @param request a request that a [WireValidator] has checked
    ReceivedRequestPayload(RequestMapper<T, ?> mapper, WireBytes request) {
        this.mapper = mapper;
        this.encoded = new EncodedRequestPayload<>(mapper, request, mapper.itemCount(request));
        this.data = new Lazy<>(encoded::data);
        this.resourceAttributes = new Lazy<>(encoded::resourceAttributes);
    }

    @Override
    public Signal<T> signal() {
        return mapper.signal();
    }

    @Override
    public T data() {
        return data.get();
    }

    @Override
    public long itemCount() {
        return encoded.itemCount();
    }

    @Override
    public List<Attributes> resourceAttributes() {
        return resourceAttributes.get();
    }

    @Override
    public Payload<T> withData(T replacement) {
        Objects.requireNonNull(replacement, "replacement");
        return data.isComputed() && replacement == data.get() ? this : new DomainRequestPayload<>(mapper, replacement);
    }

    @Override
    public List<Payload<T>> splitEncoded(long maxBytes) {
        return encoded.splitEncoded(maxBytes);
    }

    /// The request alone, without what has been decoded of it.
    EncodedRequestPayload<T> encoded() {
        return encoded;
    }

    boolean isDecoded() {
        return data.isComputed();
    }
}
