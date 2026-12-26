package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.model.SignalData;
import java.nio.ByteBuffer;
import org.jspecify.annotations.Nullable;

/// A payload in memory with the weight the queue charges for it, so nothing is weighed twice.
///
/// @param bytes   its weight, zero only when it holds no items
/// @param encoded its encoding, or null when weighing it took none that is worth keeping
public record WeighedPayload<T extends SignalData>(Payload<T> payload, long bytes, @Nullable ByteBuffer encoded)
        implements StoredPayload<T> {

    public WeighedPayload(Payload<T> payload, long bytes) {
        this(payload, bytes, null);
    }

    /// The encoding by `codec`, which weighed the payload if anything did.
    ByteBuffer encodedBy(PayloadCodec<T> codec) {
        return encoded == null ? codec.encode(payload) : encoded;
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
