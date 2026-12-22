package dev.nthings.otlp4j.transport.internal;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Pins the exporter counters owned by [ExporterMetrics]: `otlp4j.exporter.export.success` on an
/// acknowledged batch, `otlp4j.exporter.export.failure` on a Rejected result or a failed stage, plus
/// the item, byte, latency, and retry dimensions. Drives [ExporterMetrics#recordSend] and
/// [ExporterMetrics#recordRetry] directly, the single boundary through which the exporter facet writes.
@DisplayName("Exporter self-observability")
class ExporterMetricsTest {

    private static final ComponentId EXPORTER = ComponentId.parse("otlp/out");

    private static final String SUCCESS = "otlp4j.exporter.export.success";
    private static final String FAILURE = "otlp4j.exporter.export.failure";
    private static final String ITEMS = "otlp4j.exporter.export.items";
    private static final String BYTES = "otlp4j.exporter.export.bytes";
    private static final String DURATION = "otlp4j.exporter.export.duration.nanos";
    private static final String RETRIES = "otlp4j.exporter.export.retries";

    private static final Provenance PROV =
            new Provenance(ComponentId.parse("otlp"), ComponentKind.EXPORTER, TRACES);

    private static Payload<TracesData> tracePayload() {
        return Payload.of(TRACES, Fixtures.traceData(Fixtures.span("a", Span.Kind.SERVER)));
    }

    @DisplayName("an acknowledged export increments the success counter")
    @Test
    void acknowledgedExportCountsSuccess() {
        var registry = new RecordingGatewayMetrics();
        ExporterMetrics.from(registry, EXPORTER).recordSend(
                tracePayload(), 42L, 1_000L, DeliveryResult.accepted(PROV), null);
        assertThat(registry.counterValue(SUCCESS)).isEqualTo(1);
        assertThat(registry.counterValue(FAILURE)).isZero();
    }

    @DisplayName("a Rejected result increments the failure counter")
    @Test
    void rejectedResultCountsFailure() {
        var registry = new RecordingGatewayMetrics();
        ExporterMetrics.from(registry, EXPORTER).recordSend(
                tracePayload(), 42L, 1_000L, DeliveryResult.retryable("endpoint at capacity", PROV), null);
        assertThat(registry.counterValue(FAILURE)).isEqualTo(1);
        assertThat(registry.counterValue(SUCCESS)).isZero();
    }

    @DisplayName("a failed stage increments the failure counter")
    @Test
    void failedStageCountsFailure() {
        var registry = new RecordingGatewayMetrics();
        ExporterMetrics.from(registry, EXPORTER).recordSend(
                tracePayload(), 42L, 1_000L, null, new RuntimeException("boom"));
        assertThat(registry.counterValue(FAILURE)).isEqualTo(1);
        assertThat(registry.counterValue(SUCCESS)).isZero();
    }

    @DisplayName("a send records the payload's item count, byte size, and accumulated latency")
    @Test
    void sendRecordsItemsBytesAndLatency() {
        var registry = new RecordingGatewayMetrics();
        var payload = tracePayload();
        var expectedItems = payload.itemCount();
        var expectedBytes = 42L;
        ExporterMetrics.from(registry, EXPORTER).recordSend(
                payload, expectedBytes, 4_242L, DeliveryResult.accepted(PROV), null);
        assertThat(registry.counterValue(ITEMS)).isEqualTo(expectedItems);
        assertThat(registry.counterValue(BYTES)).isEqualTo(expectedBytes);
        assertThat(registry.counterValue(DURATION)).isEqualTo(4_242L);
    }

    @DisplayName("recordRetry increments the retry counter once per call")
    @Test
    void recordRetryCountsEachAttempt() {
        var registry = new RecordingGatewayMetrics();
        var metrics = ExporterMetrics.from(registry, EXPORTER);
        metrics.recordRetry();
        metrics.recordRetry();
        metrics.recordRetry();
        assertThat(registry.counterValue(RETRIES)).isEqualTo(3);
    }

    private static final String QUEUE_BYTES = "otlp4j.exporter.queue.bytes";

    @DisplayName("each exporter reports its own series")
    @Test
    void eachExporterReportsItsOwnSeries() {
        var registry = new RecordingGatewayMetrics();
        var other = ComponentId.parse("otlp/other");
        ExporterMetrics.from(registry, EXPORTER).recordSend(tracePayload(), 10, 1, DeliveryResult.accepted(PROV), null);
        ExporterMetrics.from(registry, other).recordSend(tracePayload(), 10, 1, null, new IllegalStateException());

        assertThat(registry.counterValue(SUCCESS, GatewayMetrics.attributes(EXPORTER))).isEqualTo(1);
        assertThat(registry.counterValue(FAILURE, GatewayMetrics.attributes(EXPORTER))).isZero();
        assertThat(registry.counterValue(FAILURE, GatewayMetrics.attributes(other))).isEqualTo(1);
    }

    @DisplayName("each queue reports refusals, losses and size under its exporter and signal")
    @Test
    void eachQueueReportsUnderItsExporterAndSignal() {
        var registry = new RecordingGatewayMetrics();
        var traces = new QueueEvents(EXPORTER, TRACES, registry);
        var metrics = new QueueEvents(EXPORTER, METRICS, registry);
        var tracesBytes = new AtomicLong(3);

        traces.refused(4, (DeliveryResult.Rejected) DeliveryResult.shuttingDown("stopping", PROV));
        traces.lost(7, "given up");
        metrics.lost(2, "given up");
        var tracesGauge = traces.size(tracesBytes::get);
        var metricsGauge = metrics.size(() -> 5);

        var tracesSeries = GatewayMetrics.attributes(EXPORTER, TRACES);
        assertThat(registry.counterValue("otlp4j.exporter.queue.refused.items", tracesSeries)).isEqualTo(4);
        assertThat(registry.counterValue("otlp4j.exporter.queue.lost.items", tracesSeries)).isEqualTo(7);
        assertThat(registry.counterValue("otlp4j.exporter.queue.lost.items")).isEqualTo(9);
        assertThat(registry.gaugeValue(QUEUE_BYTES, tracesSeries)).isEqualTo(3);
        assertThat(registry.gaugeValue(QUEUE_BYTES)).isEqualTo(8);

        tracesGauge.close();
        assertThat(registry.gaugeValue(QUEUE_BYTES, tracesSeries)).isZero();
        assertThat(registry.gaugeValue(QUEUE_BYTES)).isEqualTo(5);
        metricsGauge.close();
    }
}
