package dev.nthings.otlp4j.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.RoutingMetadata;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/// A payload held as the encoded bytes of its export request and nothing else, for a queue whose limit
/// is the memory it retains. Every view that needs the message decodes it afresh, since a kept decoding
/// would weigh several times what [#bytes] accounts for.
final class EncodedRequestPayload<T, REQ extends MessageLite, RESP extends MessageLite> implements Payload<T> {

    private final SignalCodec<T, REQ, RESP> codec;
    private final ByteString bytes;
    private final long itemCount;

    EncodedRequestPayload(SignalCodec<T, REQ, RESP> codec, REQ request) {
        this(codec, request.toByteString(), codec.protoItemCount(request));
    }

    private EncodedRequestPayload(SignalCodec<T, REQ, RESP> codec, ByteString bytes, long itemCount) {
        this.codec = Objects.requireNonNull(codec, "codec");
        this.bytes = Objects.requireNonNull(bytes, "bytes");
        this.itemCount = itemCount;
    }

    ByteString bytes() {
        return bytes;
    }

    @Override
    public SignalDescriptor<T> signal() {
        return codec.descriptor();
    }

    @Override
    public T data() {
        return decoded().data();
    }

    @Override
    public long itemCount() {
        return itemCount;
    }

    @Override
    public RoutingMetadata routingMetadata() {
        return decoded().routingMetadata();
    }

    @Override
    public Payload<T> withData(T replacement) {
        return new EncodedRequestPayload<>(codec, codec.toProto(Objects.requireNonNull(replacement, "replacement")));
    }

    /// Appends the encoded requests where the signal allows it, which keeps every byte its senders wrote,
    /// fields this version does not model included. Otherwise merges the domain batches.
    @Override
    public Payload<T> mergedWith(List<? extends Payload<T>> others) {
        if (!codec.requestsConcatenate()) {
            return Payload.super.mergedWith(others);
        }
        var requests = new ArrayList<ByteString>(others.size() + 1);
        requests.add(bytes);
        var items = itemCount;
        for (var other : others) {
            requests.add(PayloadWire.bytes(other));
            items += other.itemCount();
        }
        return new EncodedRequestPayload<>(codec, ByteString.copyFrom(requests), items);
    }

    private ProtoRequestPayload<T, REQ, RESP> decoded() {
        try {
            return new ProtoRequestPayload<>(codec, codec.parseRequest(bytes.toByteArray()));
        } catch (InvalidProtocolBufferException failure) {
            throw new UndecodablePayloadException(
                    "invalid " + codec.descriptor().signalName() + " request: " + failure.getMessage(), failure);
        }
    }

    @Override
    public String toString() {
        return "EncodedPayload(" + codec.descriptor().signalName() + ", items=" + itemCount
                + ", bytes=" + bytes.size() + ")";
    }
}
