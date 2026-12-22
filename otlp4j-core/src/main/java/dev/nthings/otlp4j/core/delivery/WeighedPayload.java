package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadSizer;

/// A payload with the weight the queue charges for it, so nothing is weighed twice.
///
/// @param payload the payload
/// @param bytes   its weight, zero only when it holds no items
record WeighedPayload<T>(Payload<T> payload, long bytes) {

    static <T> WeighedPayload<T> of(Payload<T> payload, PayloadSizer sizer) {
        var bytes = sizer.sizeOf(payload);
        if (bytes < 0 || bytes == 0 && payload.itemCount() > 0) {
            // Admitting it would let the queue hold telemetry its capacity never sees.
            throw new IllegalStateException("the payload sizer returned " + bytes + " for a "
                    + payload.signal().signalName() + " payload holding " + payload.itemCount() + " items");
        }
        return new WeighedPayload<>(payload, bytes);
    }

    long items() {
        return payload.itemCount();
    }
}
