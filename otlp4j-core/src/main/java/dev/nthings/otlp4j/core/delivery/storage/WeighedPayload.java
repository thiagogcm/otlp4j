package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadSizer;

/// A payload in memory with the weight the queue charges for it, so nothing is weighed twice.
///
/// @param payload the payload
/// @param bytes   its weight, zero only when it holds no items
public record WeighedPayload<T>(Payload<T> payload, long bytes) implements StoredPayload<T> {

    /// Weighs a payload.
    ///
    /// @throws IllegalStateException when the weight would hide its items from the queue's capacity
    public static <T> WeighedPayload<T> of(Payload<T> payload, PayloadSizer sizer) {
        var bytes = sizer.sizeOf(payload);
        if (bytes < 0 || bytes == 0 && payload.itemCount() > 0) {
            throw new IllegalStateException("the payload sizer returned " + bytes + " for a "
                    + payload.signal().signalName() + " payload holding " + payload.itemCount() + " items");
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
