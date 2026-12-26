package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/// An encoded request and nothing else, for a queue whose limit is the memory it retains. Every call decodes the batch
/// afresh, because a decoded one weighs several times its bytes.
final class EncodedRequestPayload<T extends SignalData> implements Payload<T> {

    private final RequestCodec<T> codec;
    private final WireBytes bytes;
    private final long itemCount;

    EncodedRequestPayload(RequestCodec<T> codec, WireBytes bytes, long itemCount) {
        this.codec = codec;
        this.bytes = bytes;
        this.itemCount = itemCount;
    }

    static <T extends SignalData> EncodedRequestPayload<T> encode(RequestCodec<T> codec, T data) {
        return new EncodedRequestPayload<>(codec, codec.encode(data), data.itemCount());
    }

    WireBytes bytes() {
        return bytes;
    }

    @Override
    public Signal<T> signal() {
        return codec.signal();
    }

    @Override
    public T data() {
        return read(codec::decode);
    }

    @Override
    public long itemCount() {
        return itemCount;
    }

    @Override
    public List<Attributes> resourceAttributes() {
        return read(codec::resourceAttributes);
    }

    @Override
    public Payload<T> withData(T replacement) {
        return encode(codec, Objects.requireNonNull(replacement, "replacement"));
    }

    /// Joins the encoded requests where the signal allows it, which keeps every byte their senders wrote,
    /// fields this version does not model included. Otherwise merges the batches.
    @Override
    public Payload<T> mergedWith(List<? extends Payload<T>> others) {
        if (!codec.concatenates()) {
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
        return new EncodedRequestPayload<>(codec, WireBytes.of(joined), items);
    }

    @Override
    public List<Payload<T>> splitEncoded(long maxBytes) {
        if (!codec.concatenates() || bytes.size() <= maxBytes) {
            return List.of(this);
        }
        var parts = new ArrayList<Payload<T>>();
        for (var part : RequestScanner.split(bytes, maxBytes)) {
            var items = codec.itemCount(part);
            if (items > 0) {
                parts.add(new EncodedRequestPayload<>(codec, part, items));
            }
        }
        return parts;
    }

    private <V> V read(Function<WireBytes, V> reader) {
        try {
            return reader.apply(bytes);
        } catch (IllegalArgumentException failure) {
            throw new UndecodablePayloadException(
                    "invalid " + signal() + " request: " + failure.getMessage(), failure);
        }
    }

    @Override
    public String toString() {
        return "EncodedPayload(" + signal() + ", items=" + itemCount + ", bytes=" + bytes.size() + ")";
    }
}
