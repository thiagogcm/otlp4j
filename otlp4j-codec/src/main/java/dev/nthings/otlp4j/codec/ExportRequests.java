package dev.nthings.otlp4j.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import com.google.protobuf.UnsafeByteOperations;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.nio.ByteBuffer;

/// Converts between payloads and the OTLP export requests that carry them. No caller sees a protobuf message.
public final class ExportRequests {

    private ExportRequests() {}

    /// Reads a received request. Its payload is sent on with every field the sender wrote, unless a component
    /// changes its data.
    ///
    /// @throws InvalidProtocolBufferException when `request` is not an export request of `signal` in `encoding`
    public static <T> Payload<T> decode(SignalDescriptor<T> signal, byte[] request, WireEncoding encoding)
            throws InvalidProtocolBufferException {
        return decode(RequestMapper.of(signal), request, encoding);
    }

    private static <T, REQ extends MessageLite> Payload<T> decode(
            RequestMapper<T, REQ> mapper, byte[] request, WireEncoding encoding) throws InvalidProtocolBufferException {
        var protobuf = switch (encoding) {
            case PROTOBUF -> request;
            case JSON -> JsonRequests.toProtobuf(request, mapper.type());
        };
        return new ProtoRequestPayload<>(mapper, mapper.parser().parseFrom(protobuf));
    }

    /// The payload held as its encoded request alone, so that keeping it costs its [size][#size] and sending it
    /// again costs no encoding.
    public static <T> Payload<T> encoded(Payload<T> payload) {
        return encode(payload);
    }

    /// The encoded request.
    public static ByteString bytes(Payload<?> payload) {
        return encode(payload).bytes();
    }

    /// The exact size of the encoded request.
    public static long size(Payload<?> payload) {
        return payload instanceof ProtoRequestPayload<?, ?> received
                ? received.request().getSerializedSize()
                : encode(payload).bytes().size();
    }

    private static <T> EncodedRequestPayload<T> encode(Payload<T> payload) {
        return switch (payload) {
            case EncodedRequestPayload<T> encoded -> encoded;
            case ProtoRequestPayload<T, ?> received -> received.encoded();
            case DomainRequestPayload<T> replaced -> replaced.encoded();
            default -> EncodedRequestPayload.encode(RequestMapper.of(payload.signal()), payload.data());
        };
    }

    /// Stores payloads as their encoded requests. Decoding neither parses nor copies one.
    public static <T> PayloadCodec<T> codec(SignalDescriptor<T> signal) {
        var mapper = RequestMapper.of(signal);
        return new PayloadCodec<>() {
            @Override
            public ByteBuffer encode(Payload<T> payload) {
                return bytes(payload).asReadOnlyByteBuffer();
            }

            @Override
            public Payload<T> decode(ByteBuffer bytes, long itemCount) {
                // Safe because the caller hands the buffer over.
                return new EncodedRequestPayload<>(mapper, UnsafeByteOperations.unsafeWrap(bytes), itemCount);
            }
        };
    }
}
