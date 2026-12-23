package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/// A factory for processors. It creates one typed processor bound to a signal and forwarding to the
/// next consumer in that signal's pipeline.
///
/// @param <C> the typed configuration this factory accepts
public interface ProcessorFactory<C extends ComponentConfig> extends ComponentFactory<C> {

    /// Creates one processor for `signal` that forwards to `next`.
    ///
    /// @param ctx    the create context
    /// @param config the processor configuration
    /// @param signal the signal this processor operates on
    /// @param next   the downstream consumer
    /// @param <T>    the signal's domain batch type
    /// @return the processor
    <T> Processor<T> create(
            CreateContext ctx, C config, SignalDescriptor<T> signal, SignalConsumer<T> next);

    /// A processor that replaces each batch with what `mapper` returns for it.
    ///
    /// @param type   the component type
    /// @param signal the signal it works on
    /// @param mapper returns the batch to forward, never null
    /// @param <M>    the signal's domain batch type
    /// @return the factory
    static <M> ProcessorFactory<ComponentConfig.None> map(
            String type, SignalDescriptor<M> signal, UnaryOperator<M> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return new FunctionProcessorFactory<>(type, signal, (next, _) -> (context, data) -> next.consume(
                context, data.withData(Objects.requireNonNull(mapper.apply(data.data()), "mapper returned null"))));
    }

    /// A processor that forwards the batches `predicate` accepts. It acknowledges and drops the others.
    ///
    /// @param type      the component type
    /// @param signal    the signal it works on
    /// @param predicate whether to forward a batch
    /// @param <M>       the signal's domain batch type
    /// @return the factory
    static <M> ProcessorFactory<ComponentConfig.None> filter(
            String type, SignalDescriptor<M> signal, Predicate<M> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return new FunctionProcessorFactory<>(type, signal, (next, provenance) -> (context, data) ->
                predicate.test(data.data())
                        ? next.consume(context, data)
                        : DeliveryResult.acceptedStage(provenance));
    }
}
