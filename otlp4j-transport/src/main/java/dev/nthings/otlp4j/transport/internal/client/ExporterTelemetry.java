package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

/// What one exporter reports of its exports, as metrics, spans and logs.
final class ExporterTelemetry {

    private final ComponentId exporter;
    private final ExporterMetrics metrics;
    private final GatewayTracing tracing;
    private final OutageLog outages;

    ExporterTelemetry(ComponentId exporter, OtlpExporterConfig config, ComponentContext context, Logger log) {
        this.exporter = exporter;
        this.metrics = new ExporterMetrics(context.metrics(), exporter);
        this.tracing = context.tracing();
        this.outages = new OutageLog(log, exporter, config, System::nanoTime);
    }

    /// @param origins the spans the payload comes from
    Export begin(Payload<?> payload, List<TraceContext> origins) {
        return new Export(payload, tracing.export(exporter, payload.signal(), origins));
    }

    /// One export under way.
    final class Export {

        private final long startedAt = System.nanoTime();
        private final Payload<?> payload;
        private final GatewayTracing.Span span;

        private Export(Payload<?> payload, GatewayTracing.Span span) {
            this.payload = payload;
            this.span = span;
        }

        /// The headers that carry the trace on to the destination.
        Map<String, String> traceHeaders() {
            return span.context().map(TraceContext::headers).orElse(Map.of());
        }

        /// An attempt failed and the next one begins.
        void retries(String failure) {
            metrics.recordRetry(payload.signal());
            span.retries(failure);
        }

        /// The payload could not be encoded, so nothing was sent.
        void unprepared(DeliveryResult result) {
            metrics.recordExport(payload, 0, elapsed(), result);
            span.end(result);
        }

        /// @param encoded the payload as it was sent
        /// @param result  how the export ended, or null when it was cancelled or the exporter was not started
        void ended(Payload<?> encoded, @Nullable DeliveryResult result) {
            var bytes = ExportRequests.size(encoded);
            metrics.recordExport(encoded, bytes, elapsed(), result);
            outages.ended(result);
            span.carries(encoded, bytes);
            if (result == null) {
                span.fail("the export was abandoned");
            } else {
                span.end(result);
            }
        }

        private long elapsed() {
            return System.nanoTime() - startedAt;
        }
    }
}
