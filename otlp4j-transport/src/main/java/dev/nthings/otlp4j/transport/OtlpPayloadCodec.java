package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;

/// Weighs and stores payloads as OTLP export requests, for an exporter that manages a
/// [queue][dev.nthings.otlp4j.core.delivery.QueuedExporter] itself. For any other, [OtlpQueue] is enough.
public final class OtlpPayloadCodec {

    private OtlpPayloadCodec() {}

    /// The codec for one signal. Encoding a payload that carries its request costs nothing, and so does
    /// decoding until the batch is read.
    public static <T extends SignalData> PayloadCodec<T> of(Signal<T> signal) {
        return ExportRequests.codec(signal);
    }
}
