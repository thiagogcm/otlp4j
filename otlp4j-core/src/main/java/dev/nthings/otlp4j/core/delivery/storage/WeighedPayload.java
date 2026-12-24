package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;

/// A payload in memory with the weight the queue charges for it, so nothing is weighed twice.
///
/// @param bytes   its weight, zero only when it holds no items
public record WeighedPayload<T extends SignalData>(Payload<T> payload, long bytes) implements StoredPayload<T> {

    /// Weighs a payload.
    ///
    /// @throws IllegalStateException when the weight would hide its items from the queue's capacity
    public static <T extends SignalData> WeighedPayload<T> of(Payload<T> payload, PayloadSizer<T> sizer) {
        var bytes = sizer.sizeOf(payload);
        if (bytes < 0 || bytes == 0 && payload.itemCount() > 0) {
            throw new IllegalStateException("the payload sizer returned " + bytes + " for a "
                    + payload.signal().name() + " payload holding " + payload.itemCount() + " items");
        }
        return new WeighedPayload<>(payload, bytes);
    }

    @Override
    public long items() {
        return payload.itemCount();
    }

    @Override
    public Payload<T> load() {
        return payload;
    }
}
