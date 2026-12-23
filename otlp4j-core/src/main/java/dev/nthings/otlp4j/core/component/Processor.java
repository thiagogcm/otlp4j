package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;

/// Changes or drops the telemetry of one pipeline, and passes on the rest.
public interface Processor<T> extends Component, SignalConsumer<T> {
}
