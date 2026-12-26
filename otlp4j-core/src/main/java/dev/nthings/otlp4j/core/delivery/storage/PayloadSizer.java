package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.model.SignalData;

/// Weighs a payload as [PayloadCodec#sizeOf] does.
@FunctionalInterface
public interface PayloadSizer<T extends SignalData> {

    long sizeOf(Payload<T> payload);

    /// Weighs a payload.
    ///
    /// @throws IllegalStateException when the weight would hide its items from the queue's capacity
    default WeighedPayload<T> weigh(Payload<T> payload) {
        return new WeighedPayload<>(payload, checked(sizeOf(payload), payload));
    }

    /// Weighs payloads by encoding them, and keeps the encoding for a storage that writes them next.
    static <T extends SignalData> PayloadSizer<T> encoding(PayloadCodec<T> codec) {
        return new PayloadSizer<>() {
            @Override
            public long sizeOf(Payload<T> payload) {
                return codec.sizeOf(payload);
            }

            @Override
            public WeighedPayload<T> weigh(Payload<T> payload) {
                var encoded = codec.encode(payload);
                return new WeighedPayload<>(payload, checked(encoded.remaining(), payload), encoded);
            }
        };
    }

    /// Weighs payloads by encoding them, and has the encoding held in place of the payload, for a storage in memory. The
    /// objects of a batch take several times what they weigh, which a capacity in encoded bytes would not count.
    static <T extends SignalData> PayloadSizer<T> replacing(PayloadCodec<T> codec) {
        return new PayloadSizer<>() {
            @Override
            public long sizeOf(Payload<T> payload) {
                return codec.sizeOf(payload);
            }

            @Override
            public WeighedPayload<T> weigh(Payload<T> payload) {
                var encoded = codec.encode(payload);
                var bytes = checked(encoded.remaining(), payload);
                return new WeighedPayload<>(codec.decode(encoded, payload.itemCount()), bytes);
            }
        };
    }

    private static long checked(long bytes, Payload<?> payload) {
        if (bytes < 0 || bytes == 0 && payload.itemCount() > 0) {
            throw new IllegalStateException("the payload sizer returned " + bytes + " for a "
                    + payload.signal().name() + " payload holding " + payload.itemCount() + " items");
        }
        return bytes;
    }
}
