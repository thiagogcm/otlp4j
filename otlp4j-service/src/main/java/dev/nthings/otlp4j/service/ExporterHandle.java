package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.model.SignalData;

/// A registered exporter, which can end pipelines of any signal it supports.
public final class ExporterHandle extends ComponentHandle implements PipelineTarget<SignalData> {

    private final ExporterFactory factory;

    ExporterHandle(ComponentId id, GatewayBuilder owner, ExporterFactory factory) {
        super(new ComponentKey(ComponentKind.EXPORTER, id), owner);
        this.factory = factory;
    }

    ExporterFactory factory() {
        return factory;
    }
}
