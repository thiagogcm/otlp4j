package dev.nthings.otlp4j.core.telemetry;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/// Where a gateway records what became of each request, as spans: one for a request that a receiver takes, and one
/// for each export. Reporting is off with [#noop]. The `otlp4j-opentelemetry` module has the implementation for
/// OpenTelemetry.
///
/// A span connects to the next one through [dev.nthings.otlp4j.core.consumer.ConsumeContext#origins], also when a
/// queue lies between them. Several threads use an implementation at once.
public interface GatewayTracing {

    /// Starts the span of a request that a receiver has read.
    ///
    /// @param headers the headers of the request by lower-case name, which may carry the trace of its sender
    Span receive(ComponentId receiver, SignalDescriptor<?> signal, Map<String, List<String>> headers);

    /// Starts the span of one export. A request that a queue delivers again gets a span for each delivery.
    ///
    /// @param origins the spans whose payloads the export carries
    Span export(ComponentId exporter, SignalDescriptor<?> signal, List<TraceContext> origins);

    /// Records nothing.
    static GatewayTracing noop() {
        return NoopGatewayTracing.INSTANCE;
    }

    /// A span that has started. It ends once, by [#end] or [#fail].
    interface Span {

        /// What connects later spans to this one, or empty when nothing is recorded.
        Optional<TraceContext> context();

        /// Describes what the span is about.
        ///
        /// @param bytes the size of the encoded request, before compression
        void carries(Payload<?> payload, long bytes);

        /// The attempt under way failed and is repeated.
        void retries(String failure);

        void end(DeliveryResult result);

        /// Ends the span of work that came to no result, such as a request that could not be decoded.
        void fail(String reason);
    }
}
