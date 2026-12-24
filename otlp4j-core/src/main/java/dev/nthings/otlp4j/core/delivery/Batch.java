package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.delivery.storage.StoredPayload;
import dev.nthings.otlp4j.model.SignalData;
import java.util.ArrayDeque;
import java.util.List;

/// The payloads one delivery carries, in arrival order. Only the [Backlog] that created a batch changes
/// it, and no longer once a worker has taken it.
final class Batch<T extends SignalData> {

    /// A payload in the queue.
    ///
    /// @param sequence its place in the order of arrival
    /// @param origins  the spans it comes from
    record Arrival<T extends SignalData>(long sequence, StoredPayload<T> part, List<TraceContext> origins) {}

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

    List<Arrival<T>> arrivals() {
        return List.copyOf(arrivals);
    }

    long items() {
        return arrivals.stream().mapToLong(arrival -> arrival.part().items()).sum();
    }

    long bytes() {
        return bytes;
    }

    boolean isEmpty() {
        return arrivals.isEmpty();
    }

    void add(Arrival<T> arrival) {
        arrivals.addLast(arrival);
        bytes += arrival.part().bytes();
    }

    StoredPayload<T> removeOldest() {
        var oldest = arrivals.removeFirst().part();
        bytes -= oldest.bytes();
        return oldest;
    }
}
