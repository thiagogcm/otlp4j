package dev.nthings.otlp4j.service.validation;

/// The kinds of problem a [Diagnostic] reports. They cover what the handle types cannot rule out.
public enum DiagnosticCode {

    /// A pipeline has neither ends nor processors.
    EMPTY_PIPELINE,

    /// Nothing feeds a pipeline.
    PIPELINE_NO_RECEIVERS,

    /// A pipeline ends nowhere.
    PIPELINE_NO_EXPORTERS,

    /// A receiver does not support the signal of a pipeline it feeds.
    RECEIVER_SIGNAL_UNSUPPORTED,

    /// A processor does not support the signal of a pipeline it is placed in.
    PROCESSOR_SIGNAL_UNSUPPORTED,

    /// An exporter does not support the signal of a pipeline it terminates.
    EXPORTER_SIGNAL_UNSUPPORTED,

    /// A connector ends a pipeline but feeds none, so what it emits would be lost.
    CONNECTOR_USED_AS_EXPORTER_ONLY,

    /// A connector feeds a pipeline but ends none, so it would have nothing to emit.
    CONNECTOR_USED_AS_RECEIVER_ONLY,

    /// A connector routes a pipeline into a pipeline that already feeds it.
    CYCLE_DETECTED,

    /// A component is registered but no pipeline references it.
    ORPHANED_COMPONENT
}
