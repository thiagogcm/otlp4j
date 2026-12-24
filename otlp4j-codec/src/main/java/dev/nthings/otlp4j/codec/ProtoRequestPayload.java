package dev.nthings.otlp4j.codec;

import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;
import java.util.Objects;

/// A received request. It becomes a batch only when a component asks for [#data()], so that a gateway that only
/// forwards telemetry does not pay for mapping it.
final class ProtoRequestPayload<T extends SignalData, REQ extends MessageLite> implements Payload<T> {

    private final RequestMapper<T, REQ> mapper;
    private final REQ request;
    private final Lazy<T> data = new Lazy<>(this::mapped);
    private final Lazy<List<Attributes>> resourceAttributes;
    private final Lazy<EncodedRequestPayload<T>> encoded;

    ProtoRequestPayload(RequestMapper<T, REQ> mapper, REQ request) {
        this.mapper = mapper;
        this.request = request;
        this.resourceAttributes = new Lazy<>(() -> mapper.resourceAttributes(request));
        this.encoded = new Lazy<>(() -> EncodedRequestPayload.of(mapper, request));
    }

    @Override
    public Signal<T> signal() {
        return mapper.signal();
    }

    @Override
    public T data() {
        return data.get();
    }

    private T mapped() {
        try {
            return mapper.toDomain(request);
        } catch (IllegalArgumentException failure) {
            throw new UndecodablePayloadException(
                    "invalid " + signal() + " request: " + failure.getMessage(), failure);
        }
    }

    @Override
    public long itemCount() {
        return mapper.itemCount(request);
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

    REQ request() {
        return request;
    }

    /// The request as bytes, serialized once for all the exporters of a fan-out.
    EncodedRequestPayload<T> encoded() {
        return encoded.get();
    }

    boolean isMapped() {
        return data.isComputed();
    }
}
