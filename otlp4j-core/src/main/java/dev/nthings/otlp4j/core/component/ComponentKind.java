package dev.nthings.otlp4j.core.component;

/// The kinds of component, as in the OpenTelemetry Collector.
public enum ComponentKind {

    /// Takes telemetry in.
    RECEIVER,

    /// Changes or drops telemetry within a pipeline.
    PROCESSOR,

    /// Sends telemetry out.
    EXPORTER,

    /// Ends one pipeline and feeds another, possibly of another signal.
    CONNECTOR
}
