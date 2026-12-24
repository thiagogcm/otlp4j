package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/// One [ExportClient] behind several components of a gateway, one per signal, so that all signals to an
/// endpoint share its connections. It shuts down with the last of them, so that a signal which is done
/// cannot stop another that still has telemetry queued.
public final class SharedClient {

    private final ExportClient client;
    private final AtomicInteger users = new AtomicInteger();

    public SharedClient(ExportClient client) {
        this.client = client;
    }

    /// The exporter of one signal.
    public <T extends SignalData> Exporter<T> forSignal(Signal<T> signal) {
        users.incrementAndGet();
        return new Facet<>(signal);
    }

    private final class Facet<T extends SignalData> implements Exporter<T> {

        private final Signal<T> signal;
        private final AtomicBoolean released = new AtomicBoolean();

        Facet(Signal<T> signal) {
            this.signal = signal;
        }

        @Override
        public DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws InterruptedException {
            return client.export(context, payload);
        }

        @Override
        public void start() {
            client.start();
        }

        @Override
        public FlushReport flush(TimeBudget budget) throws InterruptedException, TimeoutException {
            client.flush(budget);
            return FlushReport.empty();
        }

        @Override
        public void shutdown(TimeBudget budget) throws InterruptedException, TimeoutException {
            if (released.compareAndSet(false, true) && users.decrementAndGet() == 0) {
                client.shutdown(budget);
            }
        }

        @Override
        public String toString() {
            return "OtlpExporter(" + signal + ")";
        }
    }
}
