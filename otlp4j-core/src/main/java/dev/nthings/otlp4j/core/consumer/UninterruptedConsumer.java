package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

record UninterruptedConsumer<T extends SignalData>(SignalConsumer<T> delegate) implements SignalConsumer<T> {

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws Exception {
        var delivery = new FutureTask<>(() -> delegate.consume(context, payload));
        Thread.ofVirtual().name("otlp4j-uninterrupted").start(delivery);
        try {
            return delivery.get();
        } catch (ExecutionException failure) {
            throw switch (failure.getCause()) {
                case Error fatal -> throw fatal;
                case Exception thrown -> thrown;
                default -> failure;
            };
        }
    }

    @Override
    public boolean answersAtOnce() {
        return delegate.answersAtOnce();
    }
}
