package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/// Creates processors.
///
/// @param <C> the configuration type
public interface ProcessorFactory<C extends ComponentConfig> extends ComponentFactory<C> {

    /// Creates the processor of one pipeline.
    ///
    /// @param next receives what the processor lets through
    <T> Processor<T> create(
            CreateContext ctx, C config, SignalDescriptor<T> signal, SignalConsumer<T> next);

    /// A processor that replaces each batch with what `mapper` returns for it, which must not be null.
    static <M> ProcessorFactory<ComponentConfig.None> map(
            String type, SignalDescriptor<M> signal, UnaryOperator<M> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return new FunctionProcessorFactory<>(type, signal, (next, _) -> (context, data) -> next.consume(
                context, data.withData(Objects.requireNonNull(mapper.apply(data.data()), "mapper returned null"))));
    }

    /// A processor that forwards the batches `predicate` accepts. It acknowledges and drops the others.
    static <M> ProcessorFactory<ComponentConfig.None> filter(
            String type, SignalDescriptor<M> signal, Predicate<M> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return new FunctionProcessorFactory<>(type, signal, (next, provenance) -> (context, data) ->
                predicate.test(data.data())
                        ? next.consume(context, data)
                        : DeliveryResult.acceptedStage(provenance));
    }
}
