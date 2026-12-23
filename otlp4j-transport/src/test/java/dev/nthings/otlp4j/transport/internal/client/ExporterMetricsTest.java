package dev.nthings.otlp4j.transport.internal.client;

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
import dev.nthings.otlp4j.transport.internal.queue.QueueEvents;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/// The `otlp4j.exporter.export.*` instruments owned by [ExporterMetrics], driven through
/// [ExporterMetrics#recordSend] and [ExporterMetrics#recordRetries], the boundary the exporter and its
/// wire client report through, and the queue instruments owned by [QueueEvents].
@DisplayName("Exporter self-observability")
class ExporterMetricsTest {

    private static final ComponentId EXPORTER = ComponentId.parse("otlp/out");

    private static final String ITEMS = "otlp4j.exporter.export.items";
    private static final String BYTES = "otlp4j.exporter.export.bytes";
    private static final String DURATION = "otlp4j.exporter.export.duration";
    private static final String RETRIES = "otlp4j.exporter.export.retries";
    private static final String QUEUE_BYTES = "otlp4j.exporter.queue.bytes";

    private static final Provenance PROV =
            new Provenance(ComponentId.parse("otlp"), ComponentKind.EXPORTER, TRACES);

    private final RecordingGatewayMetrics registry = new RecordingGatewayMetrics();

    private static Payload<TracesData> fourSpans() {
        return Payload.of(TRACES, Fixtures.traceData(
                Fixtures.span("a", Span.Kind.SERVER), Fixtures.span("b", Span.Kind.SERVER),
                Fixtures.span("c", Span.Kind.SERVER), Fixtures.span("d", Span.Kind.SERVER)));
    }

    private static Map<String, String> series(ComponentId exporter, String outcome) {
        var attributes = new HashMap<>(GatewayMetrics.attributes(exporter, TRACES));
        attributes.put(GatewayMetrics.OUTCOME, outcome);
        return attributes;
    }

    static Stream<Arguments> settledSends() {
        return Stream.of(
                Arguments.of("accepted", DeliveryResult.accepted(PROV), null),
                Arguments.of("retryable", DeliveryResult.retryable("endpoint at capacity", PROV), null),
                Arguments.of("permanent", DeliveryResult.permanent("bad request", PROV), null),
                Arguments.of("retryable", null, new CancellationException("the caller gave up")));
    }

    @DisplayName("a send reports its items, bytes and duration under its outcome alone")
    @ParameterizedTest(name = "{0}: {1} {2}")
    @MethodSource("settledSends")
    void sendReportsUnderItsOutcome(
            String outcome, @Nullable DeliveryResult result, @Nullable Throwable failure) {
        ExporterMetrics.from(registry, EXPORTER).recordSend(fourSpans(), 42L, 4_242L, result, failure);

        assertThat(registry.counterValue(ITEMS, series(EXPORTER, outcome))).isEqualTo(4);
        assertThat(registry.counterValue(ITEMS)).isEqualTo(4);
        assertThat(registry.durations(DURATION, series(EXPORTER, outcome))).containsExactly(4_242L);
        assertThat(registry.counterValue(BYTES, GatewayMetrics.attributes(EXPORTER, TRACES))).isEqualTo(42);
    }

    @DisplayName("a partial success splits the items and is one accepted export")
    @Test
    void partialSuccessSplitsItems() {
        ExporterMetrics.from(registry, EXPORTER)
                .recordSend(fourSpans(), 42L, 7L, DeliveryResult.partial(3, "too old", PROV), null);

        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "accepted"))).isEqualTo(1);
        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "permanent"))).isEqualTo(3);
        assertThat(registry.durations(DURATION, series(EXPORTER, "accepted"))).containsExactly(7L);
        assertThat(registry.durations(DURATION, series(EXPORTER, "permanent"))).isEmpty();
    }

    @DisplayName("a destination that claims more rejections than it was sent items does not uncount any")
    @Test
    void overstatedPartialSuccessIsBounded() {
        ExporterMetrics.from(registry, EXPORTER)
                .recordSend(fourSpans(), 42L, 7L, DeliveryResult.partial(9, "all of them", PROV), null);

        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "accepted"))).isZero();
        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "permanent"))).isEqualTo(4);
    }

    @DisplayName("each exporter and signal reports its own series")
    @Test
    void eachExporterAndSignalReportsItsOwnSeries() {
        var other = ComponentId.parse("otlp/other");
        var metrics = ExporterMetrics.from(registry, EXPORTER);
        metrics.recordSend(fourSpans(), 10, 1, DeliveryResult.accepted(PROV), null);
        metrics.recordRetries(TRACES, 2);
        metrics.recordRetries(METRICS, 1);
        ExporterMetrics.from(registry, other)
                .recordSend(fourSpans(), 20, 1, DeliveryResult.permanent("no", PROV), null);

        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "accepted"))).isEqualTo(4);
        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "permanent"))).isZero();
        assertThat(registry.counterValue(ITEMS, series(other, "permanent"))).isEqualTo(4);
        assertThat(registry.counterValue(RETRIES, GatewayMetrics.attributes(EXPORTER, TRACES))).isEqualTo(2);
        assertThat(registry.counterValue(RETRIES, GatewayMetrics.attributes(EXPORTER, METRICS))).isEqualTo(1);
    }

    @DisplayName("each queue reports refusals, losses and size under its exporter and signal")
    @Test
    void eachQueueReportsUnderItsExporterAndSignal() {
        var traces = new QueueEvents(EXPORTER, TRACES, registry);
        var metrics = new QueueEvents(EXPORTER, METRICS, registry);
        var tracesBytes = new AtomicLong(3);

        traces.refused(4, DeliveryResult.shuttingDown("stopping", PROV));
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
