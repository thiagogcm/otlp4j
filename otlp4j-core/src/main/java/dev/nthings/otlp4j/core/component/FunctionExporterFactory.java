package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Objects;

/// The factory behind [ExporterFactory#of].
///
/// @param type     the component type
/// @param terminal delivers the payloads
record FunctionExporterFactory(String type, ExporterFactory.Terminal terminal)
        implements ExporterFactory<ComponentConfig.None> {

    FunctionExporterFactory {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(terminal, "terminal");
    }

    @Override
    public ComponentConfig.None defaultConfig() {
        return ComponentConfig.NONE;
    }

    @Override
    public <T> Exporter<T> create(CreateContext ctx, ComponentConfig.None config, SignalDescriptor<T> signal) {
        var provenance = new Provenance(ctx.id(), ComponentKind.EXPORTER, signal);
        return (context, data) -> terminal.consume(context, data, provenance);
    }
}
