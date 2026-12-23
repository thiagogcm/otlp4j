package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;

/// What can feed a pipeline.
public sealed interface PipelineSource permits ReceiverHandle, ConnectorHandle {

    ComponentId id();
}
