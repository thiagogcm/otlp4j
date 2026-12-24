package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.io.IOException;

/// A payload a delivery queue has admitted, wherever its [QueueStorage] keeps it. Its weight and item
/// count are at hand; the payload itself may have to be read.
public interface StoredPayload<T extends SignalData> {

    /// What the payload counts against the queue's capacity.
    long bytes();

    long items();

    /// Returns the payload, reading it when it is not in memory.
    ///
    /// @throws IOException when it cannot be read back as it was stored
    Payload<T> load() throws IOException;
}
