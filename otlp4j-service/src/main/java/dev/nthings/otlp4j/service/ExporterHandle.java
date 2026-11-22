package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;

/// A registered exporter, usable as a pipeline target. The gateway creates one exporter per signal
/// the handle terminates, however many pipelines of that signal name it.
public final class ExporterHandle extends ComponentHandle implements PipelineTarget {

    <C extends ComponentConfig> ExporterHandle(
            ComponentId id, GatewayBuilder owner, ExporterFactory<C> factory, C config) {
        super(id, owner, ComponentKind.EXPORTER, factory, config);
    }

    @SuppressWarnings("unchecked")
    <T> Exporter<T> create(CreateContext ctx, SignalDescriptor<T> signal) {
        return ((ExporterFactory<ComponentConfig>) factory()).create(ctx, config(), signal);
    }
}
