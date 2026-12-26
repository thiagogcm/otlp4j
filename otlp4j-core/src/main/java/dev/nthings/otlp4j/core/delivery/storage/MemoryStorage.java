package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;

/// Keeps payloads as the objects they are, which [PayloadSizer#replacing] makes about as small as their
/// encoding. They are gone when the process ends.
public final class MemoryStorage<T extends SignalData> implements QueueStorage<T> {

    @Override
    public boolean isDurable() {
        return false;
    }

    @Override
    public List<Recovered<T>> open() {
        return List.of();
    }

    @Override
    public List<WeighedPayload<T>> store(List<WeighedPayload<T>> parts, ClientMetadata metadata) {
        return parts;
    }

    @Override
    public void commit(List<? extends StoredPayload<T>> stored) {}

    @Override
    public void remove(List<? extends StoredPayload<T>> finished) {}

    @Override
    public boolean isClosed() {
        return false;
    }

    @Override
    public long close() {
        return 0;
    }
}
