package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import java.util.List;

/// Keeps payloads as the objects they are. They are gone when the process ends.
final class MemoryStorage<T> implements QueueStorage<T> {

    @Override
    public boolean isDurable() {
        return false;
    }

    @Override
    public List<Recovered<T>> open() {
        return List.of();
    }

    @Override
    public Prepared<T> prepare(List<WeighedPayload<T>> parts, ClientMetadata metadata) {
        return () -> parts;
    }

    @Override
    public void commit(List<? extends StoredPayload<T>> stored) {}

    @Override
    public void remove(List<? extends StoredPayload<T>> finished) {}

    @Override
    public long close() {
        return 0;
    }
}
