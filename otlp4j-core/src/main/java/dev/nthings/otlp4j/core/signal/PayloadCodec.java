package dev.nthings.otlp4j.core.signal;

import java.nio.ByteBuffer;

/// Turns payloads into bytes and back, for a component that keeps them outside the heap, such as an
/// exporter queue on disk. What is decoded may be read by a later version of the application, so the
/// encoding must not depend on the running process.
///
/// @param <T> the signal's domain batch type
public interface PayloadCodec<T> {

    /// Encodes a payload. A payload that cannot be encoded throws, and the component refuses it.
    ///
    /// @param payload the payload to encode
    /// @return a buffer whose remaining bytes are the encoding
    ByteBuffer encode(Payload<T> payload);

    /// Restores an encoded payload.
    ///
    /// @param bytes     the encoding, which the payload may keep and the caller no longer changes
    /// @param itemCount the item count the payload had, so that it need not be counted again
    /// @return the payload
    Payload<T> decode(ByteBuffer bytes, long itemCount);
}
