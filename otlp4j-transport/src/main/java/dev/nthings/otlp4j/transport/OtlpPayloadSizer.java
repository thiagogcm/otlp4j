package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.core.signal.PayloadSizer;

/// Weighs payloads by the size of their OTLP request, for a queue in front of a custom exporter.
public final class OtlpPayloadSizer {

    private static final PayloadSizer EXACT = PayloadWire::size;

    private OtlpPayloadSizer() {}

    /// The exact size of each payload's encoded request. A payload that does not carry its request is encoded to be
    /// measured, so weighing a batch built in process costs one encoding.
    public static PayloadSizer exact() {
        return EXACT;
    }
}
