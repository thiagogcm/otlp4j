package dev.nthings.otlp4j.core.policy;

/// What a full queue does with a payload that does not fit.
public enum OverflowPolicy {

    /// Evicts the oldest payloads until the new one fits.
    DROP_OLDEST,

    /// Acknowledges the new payload and drops it.
    DROP_NEWEST,

    /// Rejects the new payload retryably.
    FAIL
}
