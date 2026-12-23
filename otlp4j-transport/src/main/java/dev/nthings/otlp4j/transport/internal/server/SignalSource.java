package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import dev.nthings.otlp4j.transport.internal.protocol.DeliveryMetrics;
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
/// Every dispatch is measured under `otlp4j.receiver.request.*`, with the outcome the sender is told.
/// Both protocols pass here once a request is decoded, so requests refused before that, at admission or
/// as malformed, are not: their items are unknown.
///
/// @param <T> the domain batch type this signal identifies
public final class SignalSource<T> {

    private final @Nullable SignalConsumer<T> consumer;
    private final DeliveryResult noConsumerResult;
    private final Provenance provenance;
    private final @Nullable DeliveryMetrics metrics;

    /// The route for `signal` on receiver `receiverId`, delivering to `consumer`, or to nothing.
    ///
    /// @param signal     the signal routed
    /// @param receiverId the receiver results are attributed to
    /// @param consumer   the routed consumer, or null when the signal is not routed
    /// @param telemetry  the registry the signal's instruments report to
    public SignalSource(SignalDescriptor<T> signal, ComponentId receiverId, @Nullable SignalConsumer<T> consumer,
            GatewayMetrics telemetry) {
        this.provenance = new Provenance(receiverId, ComponentKind.RECEIVER, Objects.requireNonNull(signal, "signal"));
        this.consumer = consumer == null ? null : SignalConsumer.guarded(consumer, provenance);
        this.noConsumerResult = new DeliveryResult.Rejected(
                Disposition.RETRYABLE,
                DeliveryReason.NO_CONSUMER,
                "no consumer attached for " + signal.batchType().getSimpleName()
                        + "; route a consumer to accept it",
                null,
                null,
                provenance);
        // Without a registry a dispatch must not pay for the clock or for counting the items.
        this.metrics = telemetry == GatewayMetrics.noop() ? null : new DeliveryMetrics(
                telemetry, "otlp4j.receiver.request",
                "items received in requests the receiver decoded",
                "time from a decoded request to its result", receiverId, signal);
    }

    /// Forwards `payload` to the routed consumer, or answers the no-consumer rejection.
    ///
    /// @param context the per-invocation delivery context
    /// @param payload the decoded payload
    /// @return a stage completing with the delivery result
    public CompletionStage<DeliveryResult> dispatch(ConsumeContext context, Payload<T> payload) {
        if (metrics == null) {
            return deliver(context, payload);
        }
        var items = payload.itemCount();
        var startedAt = System.nanoTime();
        var delivery = deliver(context, payload);
        // The transport gets the delivery itself, so a failing registry cannot change what it answers.
        delivery.whenComplete((result, failure) -> metrics.record(items, System.nanoTime() - startedAt,
                failure == null ? result : WireFailures.rejection(failure, provenance)));
        return delivery;
    }

    private CompletionStage<DeliveryResult> deliver(ConsumeContext context, Payload<T> payload) {
        return consumer == null
                ? CompletableFuture.completedFuture(noConsumerResult)
                : consumer.consume(context, payload);
    }
}
