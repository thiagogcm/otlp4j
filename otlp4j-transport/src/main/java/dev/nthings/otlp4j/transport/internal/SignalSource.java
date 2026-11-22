package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.Payload;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.jspecify.annotations.Nullable;

/// The per-signal consumer slot a [OtlpReceiver] routes one signal's decoded payloads through.
///
/// The consumer is fixed when the receiver is built. A decoded payload is
/// forwarded verbatim to the routed consumer, whose [DeliveryResult] flows back to the transport
/// unchanged. When the signal is not routed, dispatch answers a retryable [DeliveryReason#NO_CONSUMER]
/// rejection attributed to the receiver, which the transport renders as gRPC `UNAVAILABLE` / HTTP
/// `503`. The routed consumer passes through [SignalConsumer#guarded], as a gateway's own edges do,
/// so its throw or failed stage reaches the transport as a rejection: retryable (`UNAVAILABLE` /
/// `503`) unless the payload was undecodable.
///
/// @param <T> the domain batch type this signal identifies
public final class SignalSource<T> {

    private final @Nullable SignalConsumer<T> consumer;
    private final DeliveryResult noConsumerResult;

    /// The route for `signal` on receiver `receiverId`, delivering to `consumer`, or to nothing.
    ///
    /// @param signal     the signal routed
    /// @param receiverId the receiver results are attributed to
    /// @param consumer   the routed consumer, or null when the signal is not routed
    public SignalSource(SignalDescriptor<T> signal, ComponentId receiverId, @Nullable SignalConsumer<T> consumer) {
        var provenance = new Provenance(receiverId, ComponentKind.RECEIVER, Objects.requireNonNull(signal, "signal"));
        this.consumer = consumer == null ? null : SignalConsumer.guarded(consumer, provenance);
        this.noConsumerResult = new DeliveryResult.Rejected(
                Disposition.RETRYABLE,
                DeliveryReason.NO_CONSUMER,
                "no consumer attached for " + signal.batchType().getSimpleName()
                        + "; route a consumer to accept it",
                null,
                null,
                false,
                provenance);
    }

    /// Forwards `payload` to the routed consumer, or answers the no-consumer rejection.
    ///
    /// @param context the per-invocation delivery context
    /// @param payload the decoded payload
    /// @return a stage completing with the delivery result
    public CompletionStage<DeliveryResult> dispatch(ConsumeContext context, Payload<T> payload) {
        return consumer == null
                ? CompletableFuture.completedFuture(noConsumerResult)
                : consumer.consume(context, payload);
    }
}
