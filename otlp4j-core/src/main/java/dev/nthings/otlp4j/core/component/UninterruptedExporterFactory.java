package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/// The factory behind [ExporterFactory#uninterrupted].
record UninterruptedExporterFactory(ExporterFactory delegate) implements ExporterFactory {

    @Override
    public String type() {
        return delegate.type();
    }

    @Override
    public boolean supports(Signal<?> signal) {
        return delegate.supports(signal);
    }

    @Override
    public <T extends SignalData> Exporter<T> create(ComponentContext ctx, Signal<T> signal) {
        return new UninterruptedExporter<>(delegate.create(ctx, signal));
    }

    private static final class UninterruptedExporter<T extends SignalData> implements Exporter<T> {

        private final Exporter<T> exporter;

        /// One for each payload the exporter works on, whether its sender still waits or has left.
        private final Set<CountDownLatch> deliveries = ConcurrentHashMap.newKeySet();

        UninterruptedExporter(Exporter<T> exporter) {
            this.exporter = exporter;
        }

        @Override
        public DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws Exception {
            var ended = new CountDownLatch(1);
            deliveries.add(ended);
            return SignalConsumer.<T>uninterrupted((_, _) -> {
                try {
                    return exporter.consume(context, payload);
                } finally {
                    deliveries.remove(ended);
                    ended.countDown();
                }
            }).consume(context, payload);
        }

        @Override
        public boolean answersAtOnce() {
            return exporter.answersAtOnce();
        }

        @Override
        public void start() throws Exception {
            exporter.start();
        }

        @Override
        public FlushReport flush(TimeBudget budget) throws Exception {
            awaitDeliveries(budget);
            return exporter.flush(budget);
        }

        @Override
        public void shutdown(TimeBudget budget) throws Exception {
            try {
                awaitDeliveries(budget);
            } finally {
                exporter.shutdown(budget);
            }
        }

        private void awaitDeliveries(TimeBudget budget) throws InterruptedException, TimeoutException {
            for (var delivery : deliveries) {
                if (!delivery.await(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
                    throw new TimeoutException("a payload whose sender gave up is still being delivered");
                }
            }
        }
    }
}
