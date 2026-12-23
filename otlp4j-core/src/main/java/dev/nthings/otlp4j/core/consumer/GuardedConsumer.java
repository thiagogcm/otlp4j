package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;

record GuardedConsumer<T>(SignalConsumer<T> delegate, Provenance provenance) implements SignalConsumer<T> {

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> data) throws InterruptedException {
        try {
            var result = delegate.consume(context, data);
            return result != null
                    ? result
                    : DeliveryResult.permanent(
                            "consumer " + provenance.componentId() + " returned a null result", provenance);
        } catch (InterruptedException interrupted) {
            throw interrupted;
        } catch (Exception failure) {
            return DeliveryResult.fromFailure("consume threw", failure, provenance);
        }
    }

    @Override
    public boolean answersAtOnce() {
        return delegate.answersAtOnce();
    }
}
