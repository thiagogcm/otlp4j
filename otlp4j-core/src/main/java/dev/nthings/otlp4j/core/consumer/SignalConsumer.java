package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

/// Takes the telemetry of one signal.
public interface SignalConsumer<T> {

    /// Takes one payload and answers what became of it.
    CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data);

    /// A consumer that always answers with a result, whatever `delegate` does. An exception becomes the rejection
    /// [DeliveryResult#fromFailure] makes of it, and a null a permanent rejection. An [Error] is not caught.
    ///
    /// @param provenance the component the rejections name
    static <T> SignalConsumer<T> guarded(SignalConsumer<T> delegate, Provenance provenance) {
        Objects.requireNonNull(delegate, "delegate");
        return delegate instanceof GuardedConsumer<T> guarded
                ? guarded
                : new GuardedConsumer<>(delegate, Objects.requireNonNull(provenance, "provenance"));
    }
}
