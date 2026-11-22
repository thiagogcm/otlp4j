package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;

/// The graph [ExporterFactory] for the OTLP exporter, type `otlp`. The configuration's [OtlpProtocol]
/// selects OTLP/gRPC or OTLP/HTTP; the default configuration exports OTLP/gRPC to localhost port 4317.
///
/// The factory builds one [OtlpExporter] per component id, through the build-scoped
/// [CreateContext#sharedComponents], and hands each per-signal pipeline a facet of it, so one wire
/// client serves every signal that terminates at one endpoint. When the config has a queue, each facet
/// is wrapped in its own delivery queue, so an exporter id has one queue per signal and a stalled
/// destination holds back only its own queues.
public final class OtlpExporterFactory implements ExporterFactory<OtlpExporterConfig> {

    /// The component type name of the OTLP exporter.
    public static final String TYPE = "otlp";

    /// Creates the OTLP exporter factory.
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
        OtlpExporter exporter = ctx.sharedComponents().computeIfAbsent(ctx.id(), () ->
                new OtlpExporter(config, ctx.id(), ctx.base().metrics()));
        return config.queue() == null ? exporter.facet(signal) : exporter.queuedFacet(signal);
    }
}
