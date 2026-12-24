package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.model.SignalData;

/// What can feed a pipeline.
///
/// @param <T> the batches of the pipelines it feeds; [SignalData] when it feeds those of any signal
public sealed interface PipelineSource<T extends SignalData> permits ReceiverHandle, InputHandle, ConnectorHandle {

    /// The id of the component.
    ComponentId id();
}
