package dev.nthings.otlp4j.codec;

import com.google.protobuf.MessageLite;
import com.google.protobuf.UnsafeByteOperations;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import java.nio.ByteBuffer;

/// Stores a payload as its encoded export request, which is what an [EncodedRequestPayload] already is.
record RequestBytesCodec<T, REQ extends MessageLite, RESP extends MessageLite>(SignalCodec<T, REQ, RESP> codec)
        implements PayloadCodec<T> {

    @Override
    public ByteBuffer encode(Payload<T> payload) {
        return PayloadWire.bytes(payload).asReadOnlyByteBuffer();
    }

    @Override
    public Payload<T> decode(ByteBuffer bytes, long itemCount) {
        // Safe because the caller hands the buffer over.
        return new EncodedRequestPayload<>(codec, UnsafeByteOperations.unsafeWrap(bytes), itemCount);
    }
}
