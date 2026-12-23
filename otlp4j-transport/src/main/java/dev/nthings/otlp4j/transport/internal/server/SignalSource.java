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
import dev.nthings.otlp4j.transport.internal.protocol.DeliveryMetrics;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.jspecify.annotations.Nullable;

/// Hands the decoded payloads of one signal to the consumer routed for it, and measures each delivery under
/// `otlp4j.receiver.request.*` with the outcome the sender is told. A signal without a consumer is
/// refused retryably, with [DeliveryReason#NO_CONSUMER].
///
/// Requests refused before they are decoded do not come here, so they are not measured: the number of
/// their items is unknown.
final class SignalSource<T> {

    private final @Nullable SignalConsumer<T> consumer;
    private final Provenance provenance;
    private final @Nullable DeliveryMetrics metrics;

    /// @param consumer the routed consumer, or null when the signal is not routed
    SignalSource(SignalDescriptor<T> signal, ComponentId receiver, @Nullable SignalConsumer<T> consumer,
            GatewayMetrics telemetry) {
        this.provenance = new Provenance(receiver, ComponentKind.RECEIVER, signal);
        this.consumer = consumer == null ? null : SignalConsumer.guarded(consumer, provenance);
        // Without a registry a delivery must not pay for the clock or for counting the items.
        this.metrics = telemetry == GatewayMetrics.noop() ? null : new DeliveryMetrics(
                telemetry, "otlp4j.receiver.request",
                "items received in requests the receiver decoded",
                "time from a decoded request to its result", receiver, signal);
    }

    ComponentId receiver() {
        return provenance.componentId();
    }

    /// Delivers `payload`. The stage fails only for an [Error] of the consumer.
    CompletionStage<DeliveryResult> dispatch(ConsumeContext context, Payload<T> payload) {
        if (metrics == null) {
            return deliver(context, payload);
        }
        var items = payload.itemCount();
        var startedAt = System.nanoTime();
        var delivery = deliver(context, payload);
        // The transport gets the delivery itself, so a failing registry cannot change what it answers.
        delivery.whenComplete((result, failure) -> metrics.record(
                items, System.nanoTime() - startedAt, failure == null ? result : rejection(failure)));
        return delivery;
    }

    /// What the sender is told when serving its request failed: to send it again, unless `failure` is an
    /// [Error]. That one is not rethrown, because the client still needs an answer.
    DeliveryResult.Rejected rejection(Throwable failure) {
        try {
            return DeliveryResult.fromFailure("dispatch failed", failure, provenance);
        } catch (Error fatal) {
            return DeliveryResult.permanent("dispatch failed: " + fatal, fatal, provenance);
        }
    }

    private CompletionStage<DeliveryResult> deliver(ConsumeContext context, Payload<T> payload) {
        return consumer != null
                ? consumer.consume(context, payload)
                : CompletableFuture.completedFuture(new DeliveryResult.Rejected(
                        Disposition.RETRYABLE, DeliveryReason.NO_CONSUMER,
                        "no consumer attached for " + payload.signal().batchType().getSimpleName()
                                + "; route a consumer to accept it",
                        null, null, provenance));
    }
}
