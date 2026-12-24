package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.model.SignalData;

/// What can end a pipeline.
///
/// @param <T> the batches of the pipelines it ends; [SignalData] when it ends those of any signal
public sealed interface PipelineTarget<T extends SignalData> permits ExporterHandle, ConnectorHandle {

    /// The id of the component.
    ComponentId id();
}
