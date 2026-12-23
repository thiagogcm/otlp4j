package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;

/// What can end a pipeline.
public sealed interface PipelineTarget permits ExporterHandle, ConnectorHandle {

    ComponentId id();
}
