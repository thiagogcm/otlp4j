package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.delivery.storage.StoredPayload;
import java.util.ArrayDeque;
import java.util.List;

/// The payloads one delivery carries, in arrival order. Only the [Backlog] that created a batch changes
/// it, and no longer once a worker has taken it.
final class Batch<T> {

    /// A payload and its place in the order of arrival.
    private record Arrival<T>(long sequence, StoredPayload<T> part) {}

    private final ClientMetadata metadata;
    private final long openedAt;
    private final ArrayDeque<Arrival<T>> arrivals = new ArrayDeque<>();
    private long bytes;

    Batch(ClientMetadata metadata, long openedAt) {
        this.metadata = metadata;
        this.openedAt = openedAt;
    }

    /// The sequence of the oldest payload, which an eviction advances.
    long sequence() {
        return arrivals.getFirst().sequence();
    }

    /// The client metadata every payload of the batch shares.
    ClientMetadata metadata() {
        return metadata;
    }

    long openedAt() {
        return openedAt;
    }

    List<StoredPayload<T>> parts() {
        return arrivals.stream().map(Arrival::part).toList();
    }

    long bytes() {
        return bytes;
    }

    boolean isEmpty() {
        return arrivals.isEmpty();
    }

    void add(long sequence, StoredPayload<T> part) {
        arrivals.addLast(new Arrival<>(sequence, part));
        bytes += part.bytes();
    }

    StoredPayload<T> removeOldest() {
        var oldest = arrivals.removeFirst().part();
        bytes -= oldest.bytes();
        return oldest;
    }
}
