package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Objects;

/// What a component hands its telemetry on to. It answers with a result whatever happens behind it, and throws only
/// when the calling thread is interrupted.
@FunctionalInterface
public interface Downstream<T extends SignalData> extends SignalConsumer<T> {

    /// @throws InterruptedException when the thread was interrupted before there was an answer
    @Override
    DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws InterruptedException;

    /// Has `consumer` answer with a result whatever it does. An exception becomes the rejection
    /// [DeliveryResult#fromFailure] makes of it, and a null a permanent rejection. An [Error] is not caught.
    ///
    /// @param name names the consumer in those rejections
    static <T extends SignalData> Downstream<T> of(SignalConsumer<T> consumer, String name) {
        Objects.requireNonNull(consumer, "consumer");
        return consumer instanceof Downstream<T> downstream
                ? downstream
                : new GuardedConsumer<>(consumer, Objects.requireNonNull(name, "name"));
    }
}
