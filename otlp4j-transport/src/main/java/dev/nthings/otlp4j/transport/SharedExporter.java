package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/// One [OtlpExporter] behind several components of a gateway, one per signal, so that all signals to an
/// endpoint share its connections. It shuts down with the last of them, so that a signal which is done
/// cannot stop another that still has telemetry queued.
final class SharedExporter {

    private final OtlpExporter exporter;
    private final AtomicInteger users = new AtomicInteger();

    SharedExporter(OtlpExporter exporter) {
        this.exporter = exporter;
    }

    <T> Exporter<T> forSignal(SignalDescriptor<T> signal) {
        users.incrementAndGet();
        return new Facet<>(signal);
    }

    private final class Facet<T> implements Exporter<T> {

        private final SignalDescriptor<T> signal;
        private final AtomicBoolean released = new AtomicBoolean();

        Facet(SignalDescriptor<T> signal) {
            this.signal = signal;
        }

        @Override
        public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
            return exporter.export(context, data);
        }

        @Override
        public void start() {
            exporter.start();
        }

        @Override
        public FlushReport flush(TimeBudget budget) throws InterruptedException, TimeoutException {
            exporter.flush(budget);
            return FlushReport.empty();
        }

        @Override
        public void shutdown(TimeBudget budget) throws InterruptedException, TimeoutException {
            if (released.compareAndSet(false, true) && users.decrementAndGet() == 0) {
                exporter.shutdown(budget);
            }
        }

        @Override
        public String toString() {
            return "OtlpExporter(" + signal.signalName() + ")";
        }
    }
}
