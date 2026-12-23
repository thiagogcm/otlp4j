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
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Hands the decoded payloads of one signal to the consumer routed for it, and measures each delivery under
/// `otlp4j.receiver.request.*` with the outcome the sender is told. A signal without a consumer is
/// refused retryably, with [DeliveryReason#NO_CONSUMER].
///
/// Requests refused before they are decoded do not come here, so they are not measured: the number of
/// their items is unknown.
final class SignalSource<T> {

    private static final Logger log = LoggerFactory.getLogger(SignalSource.class);

    private final @Nullable SignalConsumer<T> consumer;
    private final Provenance provenance;
    private final @Nullable DeliveryMetrics metrics;

    /// @param consumer the routed consumer, or null when the signal is not routed
    SignalSource(SignalDescriptor<T> signal, ComponentId receiver, @Nullable SignalConsumer<T> consumer,
            GatewayMetrics metrics) {
        this.provenance = new Provenance(receiver, ComponentKind.RECEIVER, signal);
        this.consumer = consumer == null ? null : SignalConsumer.guarded(consumer, provenance);
        // Without a registry a delivery must not pay for the clock or for counting the items.
        this.metrics = metrics == GatewayMetrics.noop() ? null : new DeliveryMetrics(
                metrics, "otlp4j.receiver.request",
                "items received in requests the receiver decoded",
                "time from a decoded request to its result", receiver, signal);
    }

    ComponentId receiver() {
        return provenance.componentId();
    }

    /// Delivers `payload`. Only an [Error] of the consumer and an interruption are thrown.
    DeliveryResult dispatch(ConsumeContext context, Payload<T> payload) throws InterruptedException {
        if (metrics == null) {
            return deliver(context, payload);
        }
        var items = payload.itemCount();
        var startedAt = System.nanoTime();
        DeliveryResult result;
        try {
            result = deliver(context, payload);
        } catch (InterruptedException | Error failure) {
            record(items, startedAt, rejection(failure));
            throw failure;
        }
        record(items, startedAt, result);
        return result;
    }

    /// A failing registry cannot change what the sender is told.
    private void record(long items, long startedAt, DeliveryResult result) {
        try {
            metrics.record(items, System.nanoTime() - startedAt, result);
        } catch (RuntimeException failure) {
            log.debug("could not measure a request", failure);
        }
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

    private DeliveryResult deliver(ConsumeContext context, Payload<T> payload) throws InterruptedException {
        return consumer != null
                ? consumer.consume(context, payload)
                : new DeliveryResult.Rejected(
                        Disposition.RETRYABLE, DeliveryReason.NO_CONSUMER,
                        "no consumer attached for " + payload.signal().batchType().getSimpleName()
                                + "; route a consumer to accept it",
                        null, null, provenance);
    }
}
