package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.internal.protocol.DeliveryMetrics;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.jspecify.annotations.Nullable;

/// The `otlp4j.exporter.export.*` instruments of one exporter. An exporter carries whichever signals its
/// callers send, so those of a signal are registered when it is first exported.
final class ExporterMetrics {

    private record SignalMetrics(
            DeliveryMetrics deliveries, GatewayMetrics.LongCounter bytes, GatewayMetrics.LongCounter retries) {}

    private final GatewayMetrics telemetry;
    private final ComponentId exporter;
    private final Map<SignalDescriptor<?>, SignalMetrics> bySignal = new ConcurrentHashMap<>();

    ExporterMetrics(GatewayMetrics telemetry, ComponentId exporter) {
        this.telemetry = telemetry;
        this.exporter = exporter;
    }

    /// Records an export that ended.
    ///
    /// @param encoded the payload, as its encoded request
    /// @param nanos   the time from the first attempt to the last
    /// @param result  how it ended, or null when the caller abandoned it or the exporter was not started,
    ///                which says nothing against the payload and so counts as retryable
    void recordExport(Payload<?> encoded, long nanos, @Nullable DeliveryResult result) {
        // Without a registry an export must not pay for counting the items.
        if (telemetry == GatewayMetrics.noop()) {
            return;
        }
        var metrics = of(encoded.signal());
        metrics.bytes().add(ExportRequests.size(encoded));
        if (result == null) {
            metrics.deliveries().record(encoded.itemCount(), nanos, DeliveryMetrics.Outcome.RETRYABLE);
        } else {
            metrics.deliveries().record(encoded.itemCount(), nanos, result);
        }
    }

    /// Records an attempt after the first.
    void recordRetry(SignalDescriptor<?> signal) {
        of(signal).retries().add(1);
    }

    private SignalMetrics of(SignalDescriptor<?> signal) {
        return bySignal.computeIfAbsent(signal, this::register);
    }

    private SignalMetrics register(SignalDescriptor<?> signal) {
        var attributes = GatewayMetrics.attributes(exporter, signal);
        return new SignalMetrics(
                new DeliveryMetrics(telemetry, "otlp4j.exporter.export",
                        "items in settled exports; an item exported again counts again",
                        "time an export took, including its retries", exporter, signal),
                telemetry.counter("otlp4j.exporter.export.bytes", "By",
                        "encoded request bytes exported, before compression", attributes),
                telemetry.counter("otlp4j.exporter.export.retries", "{retry}",
                        "attempts beyond the first across all exports", attributes));
    }
}
