package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentFactory;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;

/// A registered exporter, usable as a pipeline target. The gateway creates one exporter per signal
/// the handle terminates, however many pipelines of that signal name it.
public final class ExporterHandle extends ComponentHandle implements PipelineTarget {

    private final Bound<?> bound;

    <C extends ComponentConfig> ExporterHandle(
            ComponentId id, GatewayBuilder owner, ExporterFactory<C> factory, C config) {
        super(id, owner);
        this.bound = new Bound<>(factory, config);
    }

    <T> Exporter<T> create(CreateContext ctx, SignalDescriptor<T> signal) {
        return bound.create(ctx, signal);
    }

    @Override
    ComponentKind kind() {
        return ComponentKind.EXPORTER;
    }

    @Override
    ComponentFactory<?> factory() {
        return bound.factory();
    }

    private record Bound<C extends ComponentConfig>(ExporterFactory<C> factory, C config) {
        Bound {
            requireRegistration("exporter", factory, config);
        }

        <T> Exporter<T> create(CreateContext ctx, SignalDescriptor<T> signal) {
            return factory.create(ctx, config, signal);
        }
    }
}
