package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;

/// Weighs a payload as [dev.nthings.otlp4j.core.signal.PayloadCodec#sizeOf] does.
@FunctionalInterface
public interface PayloadSizer<T extends SignalData> {

    long sizeOf(Payload<T> payload);
}
