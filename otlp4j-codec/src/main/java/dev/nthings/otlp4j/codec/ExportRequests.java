package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.nio.ByteBuffer;

/// Converts between payloads and the OTLP export requests that carry them.
public final class ExportRequests {

    private ExportRequests() {}

    /// Checks a received request. Its payload is sent on as the bytes that arrived, unless a component changes its
    /// data. It keeps `request`, which the caller hands over.
    ///
    /// @throws InvalidRequestException when `request` is not an export request of `signal` in `encoding`
    public static <T extends SignalData> Payload<T> decode(Signal<T> signal, byte[] request, WireEncoding encoding)
            throws InvalidRequestException {
        var mapper = RequestMapper.of(signal);
        var protobuf = switch (encoding) {
            case PROTOBUF -> WireBytes.of(request);
            case JSON -> JsonRequests.toProtobuf(request, mapper.type());
        };
        try {
            return new ReceivedRequestPayload<>(mapper, WireValidator.check(protobuf, mapper.type()));
        } catch (MalformedMessageException e) {
            throw new InvalidRequestException(e.getMessage(), e);
        }
    }

    /// The payload held as its encoded request alone, so that sending it again costs no encoding.
    public static <T extends SignalData> Payload<T> encoded(Payload<T> payload) {
        return encode(payload);
    }

    /// The encoded request.
    public static WireBytes bytes(Payload<?> payload) {
        return encode(payload).bytes();
    }

    /// The exact size of the encoded request.
    public static long size(Payload<?> payload) {
        return bytes(payload).size();
    }

    private static <T extends SignalData> EncodedRequestPayload<T> encode(Payload<T> payload) {
        return switch (payload) {
            case EncodedRequestPayload<T> encoded -> encoded;
            case ReceivedRequestPayload<T> received -> received.encoded();
            case DomainRequestPayload<T> replaced -> replaced.encoded();
            default -> EncodedRequestPayload.encode(RequestMapper.of(payload.signal()), payload.data());
        };
    }

    /// Weighs and stores payloads as their encoded requests. A payload that carries its request is not encoded again,
    /// and decoding neither parses nor copies one.
    public static <T extends SignalData> PayloadCodec<T> codec(Signal<T> signal) {
        var mapper = RequestMapper.of(signal);
        return new PayloadCodec<>() {
            @Override
            public long sizeOf(Payload<T> payload) {
                return size(payload);
            }

            @Override
            public ByteBuffer encode(Payload<T> payload) {
                return bytes(payload).asByteBuffer();
            }

            @Override
            public Payload<T> decode(ByteBuffer bytes, long itemCount) {
                return new EncodedRequestPayload<>(mapper, WireBytes.of(bytes), itemCount);
            }
        };
    }
}
