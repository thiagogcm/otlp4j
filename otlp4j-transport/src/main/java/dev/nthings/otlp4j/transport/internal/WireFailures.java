package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;

/// Turns a failure that escaped the dispatch seam into the [DeliveryResult.Rejected] the wire mapping
/// already knows how to render, so an exceptional path and a returned rejection share one mapping.
///
/// The classification is `DeliveryResult.fromFailure`: a failure nobody classified is retryable
/// (`UNAVAILABLE` / `503`), as in the OpenTelemetry Collector's receiver, so an upstream sender retries
/// rather than dropping data over a fault that may be transient.
///
/// **Internal.** Part of the transport layer.
final class WireFailures {

    private WireFailures() {}

    /// Classifies `failure` as a rejection attributed to `provenance`. A fatal [Error] is not rethrown:
    /// it is a permanent rejection, because the caller is a response callback and must still answer
    /// the client.
    ///
    /// @param failure    the failure that escaped the dispatcher
    /// @param provenance the receiver and signal of the request being served
    /// @return the rejection to render onto the wire
    static DeliveryResult.Rejected rejection(Throwable failure, Provenance provenance) {
        try {
            return (DeliveryResult.Rejected) DeliveryResult.fromFailure("dispatch failed", failure, provenance);
        } catch (Error fatal) {
            return (DeliveryResult.Rejected) DeliveryResult.permanent("dispatch failed: " + fatal, fatal, provenance);
        }
    }
}
