package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.NetworkBound;
import dev.nthings.otlp4j.core.component.Receiver;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import java.util.concurrent.TimeoutException;

/// Creates the OTLP receivers of a gateway, type `otlp`. Each serves every signal routed from it on one
/// port, by default OTLP/gRPC on localhost port 4317.
public final class OtlpReceiverFactory implements ReceiverFactory<OtlpReceiverConfig> {

    public static final String TYPE = "otlp";

    public OtlpReceiverFactory() {}

    @Override
    public OtlpReceiverConfig defaultConfig() {
        return OtlpReceiverConfig.defaults();
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public Receiver create(CreateContext ctx, OtlpReceiverConfig config, SignalConsumers consumers) {
        return new Component(
                new OtlpReceiver(ctx.id(), config, consumers, ctx.base().metrics(), ctx.base().clock()));
    }

    private record Component(OtlpReceiver receiver) implements Receiver, NetworkBound {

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
            return "OtlpReceiver(" + port() + ")";
        }
    }
}
