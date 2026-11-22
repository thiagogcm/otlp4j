package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Receiver;
import dev.nthings.otlp4j.core.component.ReceiverFactory;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.transport.internal.ReceiverComponentAdapter;

/// The graph [ReceiverFactory] for the OTLP receiver, type `otlp`. The configuration's protocols
/// select OTLP/gRPC, OTLP/HTTP, or both on one port; the default configuration serves OTLP/gRPC on
/// localhost port 4317. The factory creates one receiver serving every routed signal from that port,
/// and the gateway runtime exposes the bound port after startup.
public final class OtlpReceiverFactory implements ReceiverFactory<OtlpReceiverConfig> {

    /// The component type name of the OTLP receiver.
    public static final String TYPE = "otlp";

    /// Creates the OTLP receiver factory.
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
        return ReceiverComponentAdapter.create(config, consumers, ctx.base(), ctx.id());
    }
}
