package dev.nthings.otlp4j.core.signal;

import dev.nthings.otlp4j.model.SignalData;
import java.nio.ByteBuffer;

/// Weighs payloads, and turns them into bytes and back, for a component that bounds the memory of what it holds or
/// keeps it outside the heap, such as an exporter queue. What is decoded may be read by a later version of the
/// application, so the encoding must not depend on the running process.
public interface PayloadCodec<T extends SignalData> {

    /// The size of the encoding in bytes, zero only for a payload without content. A payload that cannot be weighed
    /// throws, and the component refuses it.
    default long sizeOf(Payload<T> payload) {
        return encode(payload).remaining();
    }

    /// Encodes a payload. A payload that cannot be encoded throws, and the component refuses it.
    ///
    /// @return a buffer whose remaining bytes are the encoding. They may be those of the payload itself, so the caller
    ///         must not change them
    ByteBuffer encode(Payload<T> payload);

    /// Restores an encoded payload.
    ///
    /// A queue in memory holds what this returns, and counts only the encoded bytes against its capacity. The payload
    /// should therefore keep the encoding, and build its batch each time [Payload#data()] is called.
    ///
    /// @param bytes     the encoding, which the payload may keep and the caller no longer changes
    /// @param itemCount the item count the payload had, so that it need not be counted again
    Payload<T> decode(ByteBuffer bytes, long itemCount);
}
