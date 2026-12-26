package dev.nthings.otlp4j.codec;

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
    private final WireBytes bytes;
    private final long itemCount;

    EncodedRequestPayload(RequestMapper<T, ?> mapper, WireBytes bytes, long itemCount) {
        this.mapper = mapper;
        this.bytes = bytes;
        this.itemCount = itemCount;
    }

    static <T extends SignalData, REQ extends MessageLite> EncodedRequestPayload<T> of(
            RequestMapper<T, REQ> mapper, REQ request) {
        return new EncodedRequestPayload<>(
                mapper, WireBytes.of(request.toByteArray()), mapper.itemCount(request));
    }

    static <T extends SignalData> EncodedRequestPayload<T> encode(RequestMapper<T, ?> mapper, T data) {
        return new EncodedRequestPayload<>(
                mapper, WireBytes.of(mapper.toProto(data).toByteArray()), data.itemCount());
    }

    WireBytes bytes() {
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
        var requests = new ArrayList<WireBytes>(others.size() + 1);
        requests.add(bytes);
        var items = itemCount;
        var size = bytes.size();
        for (var other : others) {
            var request = ExportRequests.bytes(other);
            requests.add(request);
            size = Math.addExact(size, request.size());
            items += other.itemCount();
        }
        var joined = new byte[size];
        var end = 0;
        for (var request : requests) {
            System.arraycopy(request.array(), request.offset(), joined, end, request.size());
            end += request.size();
        }
        return new EncodedRequestPayload<>(mapper, WireBytes.of(joined), items);
    }

    private <REQ extends MessageLite> ProtoRequestPayload<T, REQ> parsed(RequestMapper<T, REQ> mapper) {
        try {
            return new ProtoRequestPayload<>(mapper, mapper.parser().parseFrom(bytes.array(), bytes.offset(), bytes.size()));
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
