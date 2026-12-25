package dev.nthings.otlp4j.core.result;

/// What kind of failure a rejection reports. [Disposition] says whether sending the payload again can help.
public enum DeliveryReason {

    /// The producing component failed or had no room for the payload.
    LOCAL_FAILURE,

    /// The payload is larger than the producing component takes at once, whatever room it has. Parts of the payload may
    /// pass, and nothing has accepted any of it.
    TOO_LARGE,

    /// The destination rejected the payload or could not be reached.
    DOWNSTREAM,

    /// The operation did not complete in time.
    TIMEOUT,

    /// The producing component is shutting down.
    SHUTDOWN,

    /// The payload could not be decoded.
    PROTOCOL_TRANSLATION,

    /// No consumer is wired for the payload's signal.
    NO_CONSUMER
}
