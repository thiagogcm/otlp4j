package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/// The consumer [SignalConsumer#guarded] returns.
record GuardedConsumer<T>(SignalConsumer<T> delegate, Provenance provenance) implements SignalConsumer<T> {

    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
        CompletionStage<DeliveryResult> stage;
        try {
            stage = delegate.consume(context, data);
        } catch (Throwable failure) {
            return CompletableFuture.completedFuture(DeliveryResult.fromFailure("consume threw", failure, provenance));
        }
        if (stage == null) {
            return CompletableFuture.completedFuture(DeliveryResult.permanent(
                    "consumer " + provenance.componentId() + " returned a null completion stage", provenance));
        }
        return stage.handle((result, failure) -> {
            if (failure != null) {
                return DeliveryResult.fromFailure("consume failed", failure, provenance);
            }
            if (result == null) {
                return DeliveryResult.permanent(
                        "consumer " + provenance.componentId() + " completed with a null result", provenance);
            }
            return result;
        });
    }
}
