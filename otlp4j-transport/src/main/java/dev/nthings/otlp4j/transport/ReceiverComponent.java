package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.NetworkBound;
import dev.nthings.otlp4j.core.component.Receiver;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.concurrent.TimeoutException;

/// An [OtlpReceiver] as a component of a gateway.
final class ReceiverComponent implements Receiver, NetworkBound {

    private final OtlpReceiver receiver;

    private ReceiverComponent(OtlpReceiver receiver) {
        this.receiver = receiver;
    }

    static ReceiverComponent create(
            OtlpReceiverConfig config, SignalConsumers consumers, ComponentContext base, ComponentId id) {
        var builder = OtlpReceiver.builder()
                .config(config)
                .telemetry(base.metrics())
                .componentId(id)
                .clock(base.clock());
        for (var signal : consumers.signals()) {
            route(builder, consumers, signal);
        }
        return new ReceiverComponent(builder.build());
    }

    private static <T> void route(
            OtlpReceiver.Builder builder, SignalConsumers consumers, SignalDescriptor<T> signal) {
        builder.route(signal, consumers.consumer(signal));
    }

    @Override
    public void start() {
        receiver.start();
    }

    @Override
    public void shutdown(TimeBudget budget) throws InterruptedException, TimeoutException {
        receiver.shutdown(budget.remaining());
    }

    @Override
    public int port() {
        return receiver.port();
    }

    @Override
    public String toString() {
        return "OtlpReceiver(" + receiver.port() + ")";
    }
}
