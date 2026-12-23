package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import java.util.Objects;

/// Takes the telemetry of one signal.
public interface SignalConsumer<T> {

    /// Takes one payload and answers what became of it. The caller's thread waits for the answer, so a caller runs
    /// this on a virtual thread, and interrupts that thread when it no longer needs the answer.
    ///
    /// @throws InterruptedException when the thread was interrupted before there was an answer
    DeliveryResult consume(ConsumeContext context, Payload<T> data) throws InterruptedException;

    /// A consumer that answers with a result whatever `delegate` does, unless it is interrupted. An exception becomes
    /// the rejection [DeliveryResult#fromFailure] makes of it, and a null a permanent rejection. An [Error] is not
    /// caught.
    ///
    /// @param provenance the component the rejections name
    static <T> SignalConsumer<T> guarded(SignalConsumer<T> delegate, Provenance provenance) {
        Objects.requireNonNull(delegate, "delegate");
        return delegate instanceof GuardedConsumer<T> guarded
                ? guarded
                : new GuardedConsumer<>(delegate, Objects.requireNonNull(provenance, "provenance"));
    }
}
