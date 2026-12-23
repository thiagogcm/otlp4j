package dev.nthings.otlp4j.codec;

import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import dev.nthings.otlp4j.model.Attributes;
import java.util.List;
import java.util.Objects;

/// A pass-through payload carrying a decoded OTLP request. Its domain representation is decoded lazily
/// only when a component explicitly calls [#data()], preserving receive-to-export forwarding without a
/// domain allocation.
final class ProtoRequestPayload<T, REQ extends MessageLite, RESP extends MessageLite> implements Payload<T> {

    private final SignalCodec<T, REQ, RESP> codec;
    private final REQ request;
    private final List<Attributes> resourceAttributes;
    private volatile T data;
    private volatile EncodedRequestPayload<T, REQ, RESP> encoded;

    ProtoRequestPayload(SignalCodec<T, REQ, RESP> codec, REQ request) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.request = Objects.requireNonNull(request, "request");
        this.resourceAttributes = codec.resourceAttributes(request);
    }

    @Override
    public SignalDescriptor<T> signal() {
        return codec.descriptor();
    }

    @Override
    public T data() {
        var value = data;
        if (value == null) {
            synchronized (this) {
                value = data;
                if (value == null) {
                    value = decode();
                    data = value;
                }
            }
        }
        return value;
    }

    private T decode() {
        try {
            return codec.toDomain(request);
        } catch (IllegalArgumentException failure) {
            throw new UndecodablePayloadException(
                    "invalid " + codec.descriptor().signalName() + " request: " + failure.getMessage(), failure);
        }
    }

    @Override
    public long itemCount() {
        return codec.protoItemCount(request);
    }

    @Override
    public List<Attributes> resourceAttributes() {
        return resourceAttributes;
    }

    @Override
    public Payload<T> withData(T replacement) {
        Objects.requireNonNull(replacement, "replacement");
        return replacement == data ? this : new DomainRequestPayload<>(codec, replacement);
    }

    REQ request() {
        return request;
    }

    /// The request as bytes, serialized once for all the exporters of a fan-out.
    EncodedRequestPayload<T, REQ, RESP> encoded() {
        var value = encoded;
        if (value == null) {
            synchronized (this) {
                value = encoded;
                if (value == null) {
                    value = new EncodedRequestPayload<>(codec, request);
                    encoded = value;
                }
            }
        }
        return value;
    }

    boolean dataMaterialized() {
        return data != null;
    }
}
