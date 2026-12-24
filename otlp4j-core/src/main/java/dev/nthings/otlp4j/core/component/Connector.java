package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.model.SignalData;

/// Ends the pipelines of one signal and feeds pipelines of another, for example with metrics derived from
/// spans.
///
/// @param <I> the batch type it consumes
public interface Connector<I extends SignalData> extends Component, SignalConsumer<I> {
}
