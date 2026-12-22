package dev.nthings.otlp4j.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Objects;

/**
 * Qualified-internal bridge between typed core payloads and OTLP protobuf requests.
 *
 * <p>This class is exported only to the bundled transport module. It intentionally
 * does not belong to the application API: core payloads never expose wire representations, request
 * serialization, or generated protobuf types.
 */
public final class PayloadWire {

    private PayloadWire() {}

    /** Wraps a decoded request for lazy domain conversion and wire pass-through. */
    public static <T, REQ extends MessageLite, RESP extends MessageLite> Payload<T> proto(
            SignalCodec<T, REQ, RESP> codec, REQ request) {
        return new ProtoRequestPayload<>(codec, request);
    }

    /**
     * Returns {@code payload} held as its encoded export request alone, so that keeping it costs its
     * {@linkplain #size(Payload) size} and sending it again costs no encoding. A payload received over
     * OTLP keeps every field its sender wrote. A payload backed by a request encodes once, however many
     * exporters ask.
     *
     * @param payload the payload to encode
     * @param <T> the domain batch type
     * @return the encoded payload
     */
    @SuppressWarnings("unchecked")
    public static <T> Payload<T> encoded(Payload<T> payload) {
        return (Payload<T>) encode(payload);
    }

    /** Returns the encoded export request of {@code payload}, encoding it when it is not already. */
    public static ByteString bytes(Payload<?> payload) {
        return encode(payload).bytes();
    }

    /** Returns the exact encoded request size, without exposing its protobuf representation. */
    public static long size(Payload<?> payload) {
        return switch (Objects.requireNonNull(payload, "payload")) {
            case ProtoRequestPayload<?, ?, ?> proto -> proto.request().getSerializedSize();
            case DomainRequestPayload<?, ?, ?> domain -> domain.encoded().bytes().size();
            case EncodedRequestPayload<?, ?, ?> encoded -> encoded.bytes().size();
            default -> requestSize(payload);
        };
    }

    /**
     * Returns the codec that turns payloads of {@code signal} into their encoded export requests and back.
     * It neither parses nor copies a request it decodes, and keeps every field its sender wrote.
     */
    public static <T> PayloadCodec<T> codec(SignalDescriptor<T> signal) {
        return new RequestBytesCodec<>(SignalCodec.forDescriptor(signal));
    }

    private static <T> long requestSize(Payload<T> payload) {
        return SignalCodec.forDescriptor(payload.signal()).toProto(payload.data()).getSerializedSize();
    }

    private static EncodedRequestPayload<?, ?, ?> encode(Payload<?> payload) {
        return switch (Objects.requireNonNull(payload, "payload")) {
            case EncodedRequestPayload<?, ?, ?> encoded -> encoded;
            case ProtoRequestPayload<?, ?, ?> proto -> proto.encoded();
            case DomainRequestPayload<?, ?, ?> domain -> domain.encoded();
            default -> encodeDomain(payload);
        };
    }

    private static <T> EncodedRequestPayload<T, ?, ?> encodeDomain(Payload<T> payload) {
        return encodeDomain(SignalCodec.forDescriptor(payload.signal()), payload.data());
    }

    private static <T, REQ extends MessageLite, RESP extends MessageLite> EncodedRequestPayload<T, REQ, RESP>
            encodeDomain(SignalCodec<T, REQ, RESP> codec, T data) {
        return new EncodedRequestPayload<>(codec, codec.toProto(data));
    }
}
