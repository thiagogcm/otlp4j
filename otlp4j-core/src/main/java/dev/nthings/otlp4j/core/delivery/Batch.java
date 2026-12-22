package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import java.util.ArrayDeque;
import java.util.List;

/// The payloads one delivery carries, in arrival order. Only the [Backlog] that created a batch changes
/// it, and no longer once a worker has taken it.
final class Batch<T> {

    private final long sequence;
    private final ClientMetadata metadata;
    private final long openedAt;
    private final ArrayDeque<WeighedPayload<T>> parts = new ArrayDeque<>();
    private long bytes;

    Batch(long sequence, ClientMetadata metadata, long openedAt) {
        this.sequence = sequence;
        this.metadata = metadata;
        this.openedAt = openedAt;
    }

    long sequence() {
        return sequence;
    }

    /// The client metadata every payload of the batch shares.
    ClientMetadata metadata() {
        return metadata;
    }

    long openedAt() {
        return openedAt;
    }

    List<WeighedPayload<T>> parts() {
        return List.copyOf(parts);
    }

    long bytes() {
        return bytes;
    }

    boolean isEmpty() {
        return parts.isEmpty();
    }

    void add(WeighedPayload<T> part) {
        parts.addLast(part);
        bytes += part.bytes();
    }

    WeighedPayload<T> removeOldest() {
        var oldest = parts.removeFirst();
        bytes -= oldest.bytes();
        return oldest;
    }
}
