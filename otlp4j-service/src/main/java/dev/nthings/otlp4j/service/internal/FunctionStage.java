package dev.nthings.otlp4j.service.internal;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;

/// A pipeline stage made of a function on the batches of one signal.
///
/// @param step what becomes of a payload, or null to drop it
public record FunctionStage<M extends SignalData>(String type, Signal<M> signal, Step<M> step)
        implements ProcessorFactory {

    /// Makes a payload out of another.
    @FunctionalInterface
    public interface Step<M extends SignalData> {
        @Nullable Payload<M> apply(Payload<M> payload);
    }

    /// A stage that drops the batches `predicate` refuses.
    @SuppressWarnings("unchecked")
    public static <M extends SignalData> ProcessorFactory filter(Signal<?> signal, Predicate<? super M> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return new FunctionStage<>(
                "filter", (Signal<M>) signal, payload -> predicate.test(payload.data()) ? payload : null);
    }

    /// A stage that replaces each batch.
    @SuppressWarnings("unchecked")
    public static <M extends SignalData> ProcessorFactory map(Signal<?> signal, UnaryOperator<M> transform) {
        Objects.requireNonNull(transform, "transform");
        return new FunctionStage<>("map", (Signal<M>) signal, payload -> payload.withData(
                Objects.requireNonNull(transform.apply(payload.data()), "the function returned null")));
    }

    @Override
    public boolean supports(Signal<?> candidate) {
        return signal == candidate;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends SignalData> Processor<T> create(ComponentContext ctx, Signal<T> requested, Downstream<T> next) {
        // The gateway checks that the signals are the same, and so are their batch types.
        return new Running<>((Step<T>) step, next);
    }

    private record Running<T extends SignalData>(Step<T> step, Downstream<T> next) implements Processor<T> {

        @Override
        public DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws InterruptedException {
            var changed = step.apply(payload);
            return changed == null ? DeliveryResult.accepted() : next.consume(context, changed);
        }

        @Override
        public boolean answersAtOnce() {
            return next.answersAtOnce();
        }
    }
}
