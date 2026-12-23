package dev.nthings.otlp4j.service.validation;

/// The kinds of problem a [Diagnostic] reports. They cover what the handle types cannot rule out.
public enum DiagnosticCode {

    /// A pipeline has no receivers, no processors, and no exporters.
    EMPTY_PIPELINE,

    /// A pipeline has no receivers (and no connector routed as a receiver).
    PIPELINE_NO_RECEIVERS,

    /// A pipeline has no exporters (and no connector routed as an exporter).
    PIPELINE_NO_EXPORTERS,

    /// A receiver does not support the signal of a pipeline it feeds.
    RECEIVER_SIGNAL_UNSUPPORTED,

    /// A processor does not support the signal of a pipeline it is placed in.
    PROCESSOR_SIGNAL_UNSUPPORTED,

    /// An exporter does not support the signal of a pipeline it terminates.
    EXPORTER_SIGNAL_UNSUPPORTED,

    /// A connector does not declare support for the signal pair it is asked to bridge.
    CONNECTOR_PAIR_UNSUPPORTED,

    /// A connector is routed as an exporter in some pipeline but never as a receiver, so its emitted
    /// signal is dropped.
    CONNECTOR_USED_AS_EXPORTER_ONLY,

    /// A connector is routed as a receiver in some pipeline but never as an exporter, so it has no
    /// upstream to consume.
    CONNECTOR_USED_AS_RECEIVER_ONLY,

    /// The pipelines that feed a connector, or those it feeds, carry more than one signal. One connector
    /// bridges one pair of signals.
    CONNECTOR_MULTIPLE_DISTINCT_PAIRS,

    /// The same processor id appears more than once in one pipeline's processor list.
    DUPLICATE_PROCESSOR_IN_PIPELINE,

    /// A connector routes a pipeline into a pipeline that already feeds it.
    CYCLE_DETECTED,

    /// A component is registered but no pipeline references it.
    ORPHANED_COMPONENT
}
