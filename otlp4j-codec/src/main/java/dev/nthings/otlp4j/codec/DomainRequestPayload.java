package dev.nthings.otlp4j.codec;

import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Attributes;
import java.util.List;
import java.util.Objects;

/// A codec-backed domain payload. The export request is encoded lazily and the bytes are kept, so the
/// exporters of a fan-out share one encoding.
final class DomainRequestPayload<T, REQ extends MessageLite, RESP extends MessageLite> implements Payload<T> {

    private final SignalCodec<T, REQ, RESP> codec;
    private final T data;
    private final List<Attributes> resourceAttributes;
    private volatile EncodedRequestPayload<T, REQ, RESP> encoded;

    DomainRequestPayload(SignalCodec<T, REQ, RESP> codec, T data) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.data = Objects.requireNonNull(data, "data");
        this.resourceAttributes = codec.descriptor().resourceAttributes(data);
    }

    @Override
    public SignalDescriptor<T> signal() {
        return codec.descriptor();
    }

    @Override
    public T data() {
        return data;
    }

    @Override
    public long itemCount() {
        return codec.descriptor().itemCount(data);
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

    EncodedRequestPayload<T, REQ, RESP> encoded() {
        var value = encoded;
        if (value == null) {
            synchronized (this) {
                value = encoded;
                if (value == null) {
                    value = new EncodedRequestPayload<>(codec, codec.toProto(data));
                    encoded = value;
                }
            }
        }
        return value;
    }
}
