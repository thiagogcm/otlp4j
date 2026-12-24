package dev.nthings.otlp4j.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/// An encoded request and nothing else, for a queue whose limit is the memory it retains. What needs the
/// message parses it afresh, because a parsed one weighs several times its bytes.
final class EncodedRequestPayload<T extends SignalData> implements Payload<T> {

    private final RequestMapper<T, ?> mapper;
    private final ByteString bytes;
    private final long itemCount;

    EncodedRequestPayload(RequestMapper<T, ?> mapper, ByteString bytes, long itemCount) {
        this.mapper = mapper;
        this.bytes = bytes;
        this.itemCount = itemCount;
    }

    static <T extends SignalData, REQ extends MessageLite> EncodedRequestPayload<T> of(RequestMapper<T, REQ> mapper, REQ request) {
        return new EncodedRequestPayload<>(mapper, request.toByteString(), mapper.itemCount(request));
    }

    static <T extends SignalData> EncodedRequestPayload<T> encode(RequestMapper<T, ?> mapper, T data) {
        return new EncodedRequestPayload<>(
                mapper, mapper.toProto(data).toByteString(), data.itemCount());
    }

    ByteString bytes() {
        return bytes;
    }

    @Override
    public Signal<T> signal() {
        return mapper.signal();
    }

    @Override
    public T data() {
        return parsed(mapper).data();
    }

    @Override
    public long itemCount() {
        return itemCount;
    }

    @Override
    public List<Attributes> resourceAttributes() {
        return parsed(mapper).resourceAttributes();
    }

    @Override
    public Payload<T> withData(T replacement) {
        return encode(mapper, Objects.requireNonNull(replacement, "replacement"));
    }

    /// Joins the encoded requests where the signal allows it, which keeps every byte their senders wrote,
    /// fields this version does not model included. Otherwise merges the batches.
    @Override
    public Payload<T> mergedWith(List<? extends Payload<T>> others) {
        if (!mapper.concatenates()) {
            return Payload.super.mergedWith(others);
        }
        var requests = new ArrayList<ByteString>(others.size() + 1);
        requests.add(bytes);
        var items = itemCount;
        for (var other : others) {
            requests.add(ExportRequests.bytes(other));
            items += other.itemCount();
        }
        return new EncodedRequestPayload<>(mapper, ByteString.copyFrom(requests), items);
    }

    private <REQ extends MessageLite> ProtoRequestPayload<T, REQ> parsed(RequestMapper<T, REQ> mapper) {
        try {
            return new ProtoRequestPayload<>(mapper, mapper.parser().parseFrom(bytes));
        } catch (InvalidProtocolBufferException failure) {
            throw new UndecodablePayloadException(
                    "invalid " + signal() + " request: " + failure.getMessage(), failure);
        }
    }

    @Override
    public String toString() {
        return "EncodedPayload(" + signal() + ", items=" + itemCount + ", bytes=" + bytes.size() + ")";
    }
}
