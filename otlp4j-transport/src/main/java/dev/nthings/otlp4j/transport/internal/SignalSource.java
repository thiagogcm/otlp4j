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
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;

/// The per-signal consumer slot a [OtlpReceiver] routes one signal's decoded payloads through.
///
/// A single graph consumer is attached at wiring time; a second attach throws. A decoded payload is
/// forwarded verbatim to the attached consumer, whose [DeliveryResult] flows back to the transport
/// unchanged. When no consumer is attached, dispatch answers a retryable [DeliveryReason#NO_CONSUMER]
/// rejection attributed to the receiver, which the transport renders as gRPC `UNAVAILABLE` / HTTP
/// `503`. The attached consumer passes through [SignalConsumer#guarded], as a gateway's own edges do,
/// so its throw or failed stage reaches the transport as a rejection: retryable (`UNAVAILABLE` /
/// `503`) unless the payload was undecodable.
///
/// @param <T> the domain batch type this signal identifies
public final class SignalSource<T> {

    private final SignalDescriptor<T> signal;
    private final Provenance provenance;
    private final DeliveryResult noConsumerResult;
    private final AtomicReference<@Nullable SignalConsumer<T>> attached = new AtomicReference<>();

    public SignalSource(SignalDescriptor<T> signal, ComponentId receiverId) {
        this.signal = Objects.requireNonNull(signal, "signal");
        this.provenance = new Provenance(receiverId, ComponentKind.RECEIVER, signal);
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

    /// Attaches the single graph consumer for this signal. A second attach throws.
    ///
    /// @param consumer the graph consumer routed for this signal
    public void attach(SignalConsumer<T> consumer) {
        if (!attached.compareAndSet(null, SignalConsumer.guarded(consumer, provenance))) {
            throw new IllegalStateException(
                    "source for " + signal.batchType().getSimpleName() + " already has a consumer");
        }
    }

    /// Forwards `payload` to the attached consumer, or answers the no-consumer rejection.
    ///
    /// @param context the per-invocation delivery context
    /// @param payload the decoded payload
    /// @return a stage completing with the delivery result
    public CompletionStage<DeliveryResult> dispatch(ConsumeContext context, Payload<T> payload) {
        var consumer = attached.get();
        return consumer == null
                ? CompletableFuture.completedFuture(noConsumerResult)
                : consumer.consume(context, payload);
    }
}
