package dev.nthings.otlp4j.core.consumer;

import java.util.Map;

/// A span of the gateway's own work, as the headers that carry its trace on, such as `traceparent`. The
/// [dev.nthings.otlp4j.core.telemetry.GatewayTracing] that recorded the span chooses the headers and reads them.
public record TraceContext(Map<String, String> headers) {

    /// Copies the headers.
    public TraceContext {
        headers = Map.copyOf(headers);
    }
}
