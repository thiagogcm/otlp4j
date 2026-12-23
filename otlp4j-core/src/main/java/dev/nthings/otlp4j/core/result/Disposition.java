package dev.nthings.otlp4j.core.result;

/// Whether the sender of a rejected payload may send it again.
public enum Disposition {

    /// The failure may pass, and the sender should try again.
    RETRYABLE,

    /// Sending the payload again cannot help.
    PERMANENT
}
