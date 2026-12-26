package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.delivery.storage.StoredPayload;
import dev.nthings.otlp4j.model.SignalData;
import java.util.ArrayDeque;
import java.util.List;
import org.jspecify.annotations.Nullable;

/// The payloads one delivery carries, in arrival order. Only the [Backlog] that created a batch changes
/// it, and no longer once a worker has taken it. What a worker could not deliver goes back to the backlog as
/// a batch [of its own][#remaining].
final class Batch<T extends SignalData> {

    /// A payload in the queue.
    ///
    /// @param sequence its place in the order of arrival
    /// @param origins  the spans it comes from
    record Arrival<T extends SignalData>(long sequence, StoredPayload<T> part, List<TraceContext> origins) {}

    /// The attempts at one request.
    ///
    /// @param startedAt when the first one began
    record Attempts(int made, long startedAt) {

        static Attempts none() {
            return new Attempts(0, System.nanoTime());
        }
    }

    /// Where the delivery of a batch goes on after a retryable failure.
    ///
    /// @param payloads how many payloads, from the oldest, the failed request belongs to
    /// @param settled  how many requests of these payloads came before it. Only a payload on its own takes several
    /// @param attempts the attempts at the failed request
    /// @param dueAt    when to make the next one
    record Redelivery(int payloads, int settled, Attempts attempts, long dueAt) {}

    private final ClientMetadata metadata;
    private final long openedAt;
    private final @Nullable Redelivery redelivery;
    private final ArrayDeque<Arrival<T>> arrivals = new ArrayDeque<>();
    private long bytes;

    Batch(ClientMetadata metadata, long openedAt) {
        this(metadata, openedAt, null);
    }

    private Batch(ClientMetadata metadata, long openedAt, @Nullable Redelivery redelivery) {
        this.metadata = metadata;
        this.openedAt = openedAt;
        this.redelivery = redelivery;
    }

    /// What is left of this batch once some of its payloads are settled.
    ///
    /// @param arrivals the payloads that are not
    Batch<T> remaining(List<Arrival<T>> arrivals, Redelivery redelivery) {
        var remaining = new Batch<T>(metadata, openedAt, redelivery);
        arrivals.forEach(remaining::add);
        return remaining;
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

    /// How to go on with a batch that was delivered in part or not at all, or null before the first attempt.
    @Nullable Redelivery redelivery() {
        return redelivery;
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

    /// The number of payloads.
    int size() {
        return arrivals.size();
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
