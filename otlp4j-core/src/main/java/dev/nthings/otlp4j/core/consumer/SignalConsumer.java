package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

/// A consumer of one signal's typed telemetry payload.
///
/// @param <T> the signal's domain batch type
public interface SignalConsumer<T> {

    /// Consumes one payload, returning a stage that completes with the delivery result. The result
    /// carries the consumer's provenance and the retry, reason, and downstream disposition of the
    /// outcome.
    ///
    /// @param context the per-invocation delivery context
    /// @param data    the typed payload to consume
    /// @return a stage completing with the delivery result
    CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data);

    /// Wraps `delegate` so that every invocation ends in a delivery result. A synchronous throw and an
    /// exceptionally completed stage become the rejection [DeliveryResult#fromFailure] classifies, and
    /// a null stage or a null result becomes a permanent rejection, each attributed to `provenance`. A
    /// fatal `Error` is not converted: it propagates to the caller or stays on the stage.
    ///
    /// Every boundary that calls a component it does not own, a gateway edge or a wire receiver's
    /// route, delivers through this one guard, so a defective component cannot leak an exception into
    /// its caller's result handling. Guarding a consumer this method returned returns it unchanged.
    ///
    /// @param delegate   the consumer to invoke
    /// @param provenance the component the normalized rejections are attributed to
    /// @param <T>        the signal's domain batch type
    /// @return a consumer that never throws a non-fatal failure and never yields a null result
    static <T> SignalConsumer<T> guarded(SignalConsumer<T> delegate, Provenance provenance) {
        Objects.requireNonNull(delegate, "delegate");
        return delegate instanceof GuardedConsumer<T> guarded
                ? guarded
                : new GuardedConsumer<>(delegate, Objects.requireNonNull(provenance, "provenance"));
    }
}
