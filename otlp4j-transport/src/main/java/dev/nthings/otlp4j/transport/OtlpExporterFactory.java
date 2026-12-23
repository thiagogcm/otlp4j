package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.transport.internal.queue.ExporterQueue;

/// Creates the OTLP exporters of a gateway, type `otlp`, by default to OTLP/gRPC on localhost port 4317.
///
/// The signals of one component id share the connections to their endpoint, and each has a delivery queue of
/// its own, unless the configuration has none.
public final class OtlpExporterFactory implements ExporterFactory<OtlpExporterConfig> {

    public static final String TYPE = "otlp";

    public OtlpExporterFactory() {}

    @Override
    public OtlpExporterConfig defaultConfig() {
        return OtlpExporterConfig.defaults();
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public <T> Exporter<T> create(CreateContext ctx, OtlpExporterConfig config, SignalDescriptor<T> signal) {
        var telemetry = ctx.base().metrics();
        SharedExporter shared = ctx.sharedComponents().computeIfAbsent(ctx.id(), () ->
                new SharedExporter(new OtlpExporter(config, ctx.id(), telemetry)));
        var exporter = shared.forSignal(signal);
        return config.queue() == null
                ? exporter
                : ExporterQueue.inFrontOf(exporter, config.queue(), ctx.id(), signal, config, telemetry);
    }
}
