package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;

/// A connector: a component that bridges two pipelines by consuming one signal and emitting another,
/// for example deriving a span-count metric from a traces stream. It is both a `Component` (it has
/// the lifecycle) and a `SignalConsumer` of its input signal (the upstream pipeline feeds it as a
/// terminal consumer); it emits into the consumer its factory received at creation.
///
/// @param <I> the domain batch type of the signal this connector consumes
public interface Connector<I> extends Component, SignalConsumer<I> {
}
