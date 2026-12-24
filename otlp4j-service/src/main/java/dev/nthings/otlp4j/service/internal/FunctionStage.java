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
public record FunctionStage<T extends SignalData>(String type, Step<T> step) implements ProcessorFactory<T> {

    /// Makes a payload out of another.
    @FunctionalInterface
    public interface Step<T extends SignalData> {
        @Nullable Payload<T> apply(Payload<T> payload);
    }

    /// A stage that drops the batches `predicate` refuses.
    public static <T extends SignalData> ProcessorFactory<T> filter(Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return new FunctionStage<>("filter", payload -> predicate.test(payload.data()) ? payload : null);
    }

    /// A stage that replaces each batch.
    public static <T extends SignalData> ProcessorFactory<T> map(UnaryOperator<T> transform) {
        Objects.requireNonNull(transform, "transform");
        return new FunctionStage<>("map", payload -> payload.withData(
                Objects.requireNonNull(transform.apply(payload.data()), "the function returned null")));
    }

    @Override
    public Processor<T> create(ComponentContext ctx, Signal<T> signal, Downstream<T> next) {
        return new Running<>(step, next);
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
