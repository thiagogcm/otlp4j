package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.model.SignalData;

/// Sends the telemetry of one signal out of the gateway.
public interface Exporter<T extends SignalData> extends Component, SignalConsumer<T> {
}
