package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;

/// Creates processors.
public interface ProcessorFactory extends ComponentFactory {

    /// Whether its processors work on `signal`. A gateway that needs a signal the factory does not support does not
    /// build.
    default boolean supports(Signal<?> signal) {
        return true;
    }

    /// Creates the processor of one pipeline.
    ///
    /// @param next receives what the processor lets through
    <T extends SignalData> Processor<T> create(ComponentContext ctx, Signal<T> signal, Downstream<T> next);
}
