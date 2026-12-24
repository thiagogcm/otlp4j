package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;

/// Creates processors.
///
/// @param <T> the batches its processors work on; [SignalData] when they work on those of any signal, and then they
///            hand on batches of the type they get
public interface ProcessorFactory<T extends SignalData> extends ComponentFactory {

    /// Creates the processor of one pipeline.
    ///
    /// @param signal the signal of the pipeline
    /// @param next   receives what the processor lets through
    Processor<T> create(ComponentContext ctx, Signal<T> signal, Downstream<T> next);
}
