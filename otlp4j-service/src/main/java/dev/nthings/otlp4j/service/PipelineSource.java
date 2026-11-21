package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;

/// A component that can feed a pipeline's head, the type a [PipelineBuilder#from] argument must be. A
/// receiver (an [InputHandle] included) is a source, and a connector is a source in the pipelines it
/// emits into; no other kind can be. Wiring a [ProcessorHandle] or an [ExporterHandle] as a
/// pipeline's head is therefore a compile error.
public sealed interface PipelineSource permits ReceiverHandle, ConnectorHandle {

    /// The id of the component this handle refers to.
    ///
    /// @return the component id
    ComponentId id();
}
