package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;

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
        var exporter = delegate.create(ctx, signal);
        return new UninterruptedExporter<>(exporter, SignalConsumer.uninterrupted(exporter));
    }

    private record UninterruptedExporter<T extends SignalData>(Exporter<T> exporter, SignalConsumer<T> consumer)
            implements Exporter<T> {

        @Override
        public DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws Exception {
            return consumer.consume(context, payload);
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
            return exporter.flush(budget);
        }

        @Override
        public void shutdown(TimeBudget budget) throws Exception {
            exporter.shutdown(budget);
        }
    }
}
