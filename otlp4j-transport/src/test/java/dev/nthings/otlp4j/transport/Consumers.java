package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

final class Consumers {

    private Consumers() {}

    static <T extends SignalData> SignalConsumer<T> accepting() {
        return (_, _) -> DeliveryResult.accepted();
    }

    /// Accepts every batch and adds it to `sink`.
    static <T extends SignalData> SignalConsumer<T> collecting(Collection<? super T> sink) {
        return (_, payload) -> {
            sink.add(payload.data());
            return DeliveryResult.accepted();
        };
    }

    static <T extends SignalData> SignalConsumer<T> gated(
            Runnable onEnter, CompletableFuture<DeliveryResult> gate) {
        return (context, data) -> {
            onEnter.run();
            return await(gate);
        };
    }

    static DeliveryResult await(CompletableFuture<DeliveryResult> gate) throws InterruptedException {
        try {
            return gate.get();
        } catch (ExecutionException failure) {
            throw new IllegalStateException(failure.getCause());
        }
    }
}
