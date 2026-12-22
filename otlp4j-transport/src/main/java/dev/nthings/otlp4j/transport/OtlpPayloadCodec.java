package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;

/// Stores payloads as OTLP export requests, for a persistent
/// [queue][dev.nthings.otlp4j.core.delivery.QueuedExporter] in front of a custom exporter.
public final class OtlpPayloadCodec {

    private OtlpPayloadCodec() {}

    /// The codec for one signal. Encoding a payload that carries its request costs nothing, and so does
    /// decoding until the batch is read.
    ///
    /// @param signal the signal of the payloads
    /// @param <T>    the signal's domain batch type
    /// @return the OTLP codec of `signal`
    public static <T> PayloadCodec<T> of(SignalDescriptor<T> signal) {
        return PayloadWire.codec(signal);
    }
}
