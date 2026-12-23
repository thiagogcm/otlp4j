package dev.nthings.otlp4j.transport.internal.client;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.codec.ExportRequests;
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
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

@DisplayName("Exporter self-observability")
class ExporterMetricsTest {

    private static final ComponentId EXPORTER = ComponentId.parse("otlp/out");

    private static final String ITEMS = "otlp4j.exporter.export.items";
    private static final String BYTES = "otlp4j.exporter.export.bytes";
    private static final String DURATION = "otlp4j.exporter.export.duration";
    private static final String RETRIES = "otlp4j.exporter.export.retries";

    private static final Provenance PROV =
            new Provenance(ComponentId.parse("otlp"), ComponentKind.EXPORTER, TRACES);

    private final RecordingGatewayMetrics registry = new RecordingGatewayMetrics();

    private static final Payload<TracesData> FOUR_SPANS = ExportRequests.encoded(Payload.of(TRACES, Fixtures.traceData(
            Fixtures.span("a", Span.Kind.SERVER), Fixtures.span("b", Span.Kind.SERVER),
            Fixtures.span("c", Span.Kind.SERVER), Fixtures.span("d", Span.Kind.SERVER))));

    private static Map<String, String> series(ComponentId exporter, String outcome) {
        var attributes = new HashMap<>(GatewayMetrics.attributes(exporter, TRACES));
        attributes.put(GatewayMetrics.OUTCOME, outcome);
        return attributes;
    }

    static Stream<Arguments> settledSends() {
        return Stream.of(
                Arguments.of("accepted", DeliveryResult.accepted(PROV)),
                Arguments.of("retryable", DeliveryResult.retryable("endpoint at capacity", PROV)),
                Arguments.of("permanent", DeliveryResult.permanent("bad request", PROV)),
                Arguments.of("retryable", null));
    }

    @DisplayName("a send reports its items, bytes and duration under its outcome alone")
    @ParameterizedTest(name = "{0}: {1}")
    @MethodSource("settledSends")
    void sendReportsUnderItsOutcome(String outcome, @Nullable DeliveryResult result) {
        new ExporterMetrics(registry, EXPORTER).recordExport(FOUR_SPANS, ExportRequests.size(FOUR_SPANS), 4_242L, result);

        assertThat(registry.counterValue(ITEMS, series(EXPORTER, outcome))).isEqualTo(4);
        assertThat(registry.counterValue(ITEMS)).isEqualTo(4);
        assertThat(registry.durations(DURATION, series(EXPORTER, outcome))).containsExactly(4_242L);
        assertThat(registry.counterValue(BYTES, GatewayMetrics.attributes(EXPORTER, TRACES)))
                .isEqualTo(ExportRequests.size(FOUR_SPANS));
    }

    @DisplayName("a partial success splits the items and is one accepted export")
    @Test
    void partialSuccessSplitsItems() {
        new ExporterMetrics(registry, EXPORTER)
                .recordExport(FOUR_SPANS, ExportRequests.size(FOUR_SPANS), 7L, DeliveryResult.partial(3, "too old", PROV));

        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "accepted"))).isEqualTo(1);
        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "permanent"))).isEqualTo(3);
        assertThat(registry.durations(DURATION, series(EXPORTER, "accepted"))).containsExactly(7L);
        assertThat(registry.durations(DURATION, series(EXPORTER, "permanent"))).isEmpty();
    }

    @DisplayName("a destination that claims more rejections than it was sent items does not uncount any")
    @Test
    void overstatedPartialSuccessIsBounded() {
        new ExporterMetrics(registry, EXPORTER)
                .recordExport(FOUR_SPANS, ExportRequests.size(FOUR_SPANS), 7L, DeliveryResult.partial(9, "all of them", PROV));

        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "accepted"))).isZero();
        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "permanent"))).isEqualTo(4);
    }

    @DisplayName("each exporter and signal reports its own series")
    @Test
    void eachExporterAndSignalReportsItsOwnSeries() {
        var other = ComponentId.parse("otlp/other");
        var metrics = new ExporterMetrics(registry, EXPORTER);
        metrics.recordExport(FOUR_SPANS, ExportRequests.size(FOUR_SPANS), 1, DeliveryResult.accepted(PROV));
        metrics.recordRetry(TRACES);
        metrics.recordRetry(TRACES);
        metrics.recordRetry(METRICS);
        new ExporterMetrics(registry, other)
                .recordExport(FOUR_SPANS, ExportRequests.size(FOUR_SPANS), 1, DeliveryResult.permanent("no", PROV));

        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "accepted"))).isEqualTo(4);
        assertThat(registry.counterValue(ITEMS, series(EXPORTER, "permanent"))).isZero();
        assertThat(registry.counterValue(ITEMS, series(other, "permanent"))).isEqualTo(4);
        assertThat(registry.counterValue(RETRIES, GatewayMetrics.attributes(EXPORTER, TRACES))).isEqualTo(2);
        assertThat(registry.counterValue(RETRIES, GatewayMetrics.attributes(EXPORTER, METRICS))).isEqualTo(1);
    }
}
