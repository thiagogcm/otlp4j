package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

record UninterruptedConsumer<T>(SignalConsumer<T> delegate) implements SignalConsumer<T> {

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> data) throws InterruptedException {
        var delivery = new FutureTask<>(() -> delegate.consume(context, data));
        Thread.ofVirtual().name("otlp4j-uninterrupted").start(delivery);
        try {
            return delivery.get();
        } catch (ExecutionException failure) {
            switch (failure.getCause()) {
                case InterruptedException interrupted -> throw interrupted;
                case RuntimeException thrown -> throw thrown;
                case Error fatal -> throw fatal;
                default -> throw new IllegalStateException(failure.getCause());
            }
        }
    }
}
