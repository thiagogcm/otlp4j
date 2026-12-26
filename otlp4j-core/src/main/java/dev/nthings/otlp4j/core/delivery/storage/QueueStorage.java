package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.model.SignalData;
import java.io.IOException;
import java.util.List;

/// Where a delivery queue keeps the payloads it has admitted and not finished with. The queue decides
/// what is admitted, in which order it is delivered and when it is finished; the storage only holds it.
/// Everything here may take as long as a disk does, so the queue calls none of it with its lock held.
public interface QueueStorage<T extends SignalData> {

    /// A payload an earlier run admitted and did not finish.
    record Recovered<T extends SignalData>(StoredPayload<T> payload, ClientMetadata metadata) {}

    /// Whether what is stored outlives this process, so that the queue may leave payloads for the next
    /// start instead of losing them.
    boolean isDurable();

    /// Opens the storage. Nothing can be stored before.
    ///
    /// @return what an earlier run left, oldest first
    List<Recovered<T>> open() throws IOException;

    /// Stores every part of one submission, or none. What several threads store at the same time is in any order.
    ///
    /// @return the stored parts, in order
    /// @throws IOException      when they cannot be stored now
    /// @throws RuntimeException when a part cannot be stored at all
    List<? extends StoredPayload<T>> store(List<WeighedPayload<T>> parts, ClientMetadata metadata) throws IOException;

    /// Returns once the parts of one submission are as durable as the storage promises.
    ///
    /// @param stored what [#store] returned
    /// @throws IOException when they may not be
    void commit(List<? extends StoredPayload<T>> stored) throws IOException;

    /// Discards payloads the queue has finished with. It cannot fail: a payload that could not be
    /// discarded is recovered, and delivered again, by the next run.
    void remove(List<? extends StoredPayload<T>> finished);

    /// Whether [#close] has begun. From then on [#remove] has no effect, so a payload finished later is
    /// recovered by the next run all the same.
    boolean isClosed();

    /// Closes the storage.
    ///
    /// @return the items it still holds for the next run
    long close();
}
