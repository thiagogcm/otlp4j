package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.model.SignalData;

/// Changes or drops the telemetry of one pipeline, and passes on the rest.
public interface Processor<T extends SignalData> extends Component, SignalConsumer<T> {
}
