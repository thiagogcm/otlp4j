package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Objects;

/// Takes the telemetry of one signal. Components implement it, and hand on what they let through to a [Downstream].
@FunctionalInterface
public interface SignalConsumer<T extends SignalData> {

    /// Takes one payload and answers what became of it. The caller's thread waits for the answer, so a caller runs
    /// this on a virtual thread, and interrupts that thread when it no longer needs the answer.
    ///
    /// @throws InterruptedException when the thread was interrupted before there was an answer
    /// @throws Exception            when the payload was not delivered. The gateway turns it into the rejection that
    ///                              [DeliveryResult#fromFailure] makes of it, which the sender may retry
    DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws Exception;

    /// Whether `consume` answers without waiting for a destination, as a queue does. A payload that goes to several
    /// consumers reaches those on the caller's thread, while each of the others may need a thread of its own.
    default boolean answersAtOnce() {
        return false;
    }

    /// A consumer that lets `delegate` finish each payload when the caller is interrupted. The caller still leaves at
    /// once. It is for a `delegate` that uses what an interruption closes, such as a `FileChannel` that requests share
    /// or the connections of a database pool. Each payload takes a thread of its own.
    /// Nothing waits for a payload whose caller has left, so for an exporter in a gateway use
    /// [dev.nthings.otlp4j.core.component.ExporterFactory#uninterrupted], which does.
    static <T extends SignalData> SignalConsumer<T> uninterrupted(SignalConsumer<T> delegate) {
        return new UninterruptedConsumer<>(Objects.requireNonNull(delegate, "delegate"));
    }
}
