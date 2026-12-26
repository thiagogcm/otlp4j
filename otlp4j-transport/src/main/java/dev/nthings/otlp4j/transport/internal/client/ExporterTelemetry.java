package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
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

    ExporterTelemetry(ComponentContext ctx, ExporterSettings settings, Logger log) {
        this.exporter = ctx.id();
        this.metrics = new ExporterMetrics(ctx.metrics(), exporter);
        this.tracing = ctx.tracing();
        this.outages = new OutageLog(log, exporter, settings, System::nanoTime);
    }

    /// @param origins the spans the payload comes from
    Export begin(Signal<?> signal, List<TraceContext> origins) {
        return new Export(signal, tracing.export(exporter, signal, origins));
    }

    /// One export under way. It does not hold the payload, which may weigh several times what is sent and would stay
    /// in memory through every attempt.
    final class Export {

        private final long startedAt = System.nanoTime();
        private final Signal<?> signal;
        private final GatewayTracing.Span span;

        private Export(Signal<?> signal, GatewayTracing.Span span) {
            this.signal = signal;
            this.span = span;
        }

        /// The headers that carry the trace on to the destination.
        Map<String, String> traceHeaders() {
            return span.context().map(TraceContext::headers).orElse(Map.of());
        }

        /// An attempt failed and the next one begins.
        void retries(String failure) {
            metrics.recordRetry(signal);
            span.retries(failure);
        }

        /// The payload could not be encoded, so nothing was sent.
        void unprepared(Payload<?> payload, DeliveryResult result) {
            metrics.recordExport(payload, 0, elapsed(), result);
            span.end(result);
        }

        /// @param encoded the payload as it was sent
        /// @param result  how the export ended, or null when it was cancelled or the exporter was not started
        void ended(Payload<?> encoded, @Nullable DeliveryResult result) {
            var bytes = ExportRequests.size(encoded);
            metrics.recordExport(encoded, bytes, elapsed(), result);
            outages.ended(signal, result);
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
