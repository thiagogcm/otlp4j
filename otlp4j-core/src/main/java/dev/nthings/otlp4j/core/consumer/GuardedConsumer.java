package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;

/// The [Downstream] in front of a consumer that may throw.
record GuardedConsumer<T extends SignalData>(SignalConsumer<T> delegate, String name) implements Downstream<T> {

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws InterruptedException {
        try {
            var result = delegate.consume(context, payload);
            return result != null ? result : DeliveryResult.permanent(name + " returned a null result");
        } catch (InterruptedException interrupted) {
            throw interrupted;
        } catch (Exception failure) {
            return DeliveryResult.fromFailure(name + " failed", failure);
        }
    }

    @Override
    public boolean answersAtOnce() {
        return delegate.answersAtOnce();
    }
}
