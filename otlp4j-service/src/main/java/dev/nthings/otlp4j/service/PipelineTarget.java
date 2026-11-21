package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;

/// A component that can terminate a pipeline, the type a [PipelineBuilder#to] argument must be. An
/// exporter is a target, and a connector is a target in the pipelines that feed it; no other kind can
/// be. Wiring a [ReceiverHandle] or a [ProcessorHandle] as a pipeline's terminal is therefore a
/// compile error.
public sealed interface PipelineTarget permits ExporterHandle, ConnectorHandle {

    /// The id of the component this handle refers to.
    ///
    /// @return the component id
    ComponentId id();
}
