package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;

/// Sends the telemetry of one signal out of the gateway.
public interface Exporter<T> extends Component, SignalConsumer<T> {
}
