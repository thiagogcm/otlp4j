package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;

/// Ends the pipelines of one signal and feeds pipelines of another, for example with metrics derived from
/// spans.
///
/// @param <I> the batch type it consumes
public interface Connector<I> extends Component, SignalConsumer<I> {
}
