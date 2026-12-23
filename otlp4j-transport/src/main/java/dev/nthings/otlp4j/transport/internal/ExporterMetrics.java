package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.jspecify.annotations.Nullable;

/// The single owner of the exporter's `otlp4j.exporter.export.*` instruments, so the outcome, item,
/// byte, latency, and retry accounting live in exactly one place. Each
/// [dev.nthings.otlp4j.transport.OtlpExporter] constructs one instance and hands the same object to both
/// the wire client (which alone can observe a retry attempt, since that happens inside the retry loop)
/// and its own send boundary (which records everything visible when a send settles).
///
/// An exporter carries whichever signals its callers send, so a signal's instruments are registered when
/// it is first exported.
///
/// Thread-safe, as [GatewayMetrics] implementations are required to be: an instance is shared across the
/// threads that count retries and the boundary that records the rest.
public final class ExporterMetrics {

    private static final ExporterMetrics NOOP =
            new ExporterMetrics(GatewayMetrics.noop(), ComponentId.parse("noop"));

    private record SignalMetrics(
            DeliveryMetrics deliveries, GatewayMetrics.LongCounter bytes, GatewayMetrics.LongCounter retries) {}

    private final GatewayMetrics telemetry;
    private final ComponentId exporter;
    private final Map<SignalDescriptor<?>, SignalMetrics> bySignal = new ConcurrentHashMap<>();

    private ExporterMetrics(GatewayMetrics telemetry, ComponentId exporter) {
        this.telemetry = telemetry;
        this.exporter = exporter;
    }

    /// Builds an instrument owner backed by `telemetry`. When `telemetry` is the shared
    /// [GatewayMetrics#noop] registry the shared [#noop] owner is returned, so the wire client's
    /// `metrics == noop()` guard can short-circuit the retry-accounting context read when
    /// self-observability is disabled.
    ///
    /// @param telemetry the registry the instruments report to
    /// @param exporter  the exporter the instruments are attributed to
    /// @return the instrument owner
    public static ExporterMetrics from(GatewayMetrics telemetry, ComponentId exporter) {
        return telemetry == GatewayMetrics.noop() ? NOOP : new ExporterMetrics(telemetry, exporter);
    }

    /// The shared no-op instrument owner, backed by [GatewayMetrics#noop]: what [#from] returns when
    /// self-observability is off.
    ///
    /// @return the shared no-op instance
    public static ExporterMetrics noop() {
        return NOOP;
    }

    /// Records one settled send at the exporter boundary. A send that completed exceptionally is
    /// retryable: only the caller's cancellation or an exporter that was never started ends that way,
    /// and neither says anything against the payload.
    ///
    /// @param payload         the payload that was sent
    /// @param serializedBytes the size of the encoded request
    /// @param latencyNanos    the send latency in nanoseconds, from the first attempt to the last
    /// @param result          the delivery result, or null when the send failed exceptionally
    /// @param failure         the failure the send completed with, or null on a returned result
    public void recordSend(
            Payload<?> payload,
            long serializedBytes,
            long latencyNanos,
            @Nullable DeliveryResult result,
            @Nullable Throwable failure) {
        if (this == NOOP) {
            return;
        }
        var metrics = of(payload.signal());
        metrics.bytes().add(serializedBytes);
        if (failure != null) {
            metrics.deliveries().record(payload.itemCount(), latencyNanos, DeliveryMetrics.Outcome.RETRYABLE);
        } else {
            metrics.deliveries().record(payload.itemCount(), latencyNanos, result);
        }
    }

    /// Records the attempts beyond the first that one export took. Called from the wire client once the
    /// export's request log completes.
    ///
    /// @param signal  the signal exported
    /// @param retries the number of retries
    public void recordRetries(SignalDescriptor<?> signal, int retries) {
        of(signal).retries().add(retries);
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
