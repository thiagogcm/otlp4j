package dev.nthings.otlp4j.transport.internal.client;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Exporter self-observability")
class ExporterMetricsTest {

    private static final ComponentId EXPORTER = ComponentId.parse("otlp/out");

    private static final String ITEMS = "otlp4j.exporter.export.items";
    private static final String DURATION = "otlp4j.exporter.export.duration";

    private final RecordingGatewayMetrics registry = new RecordingGatewayMetrics();

    private static final Payload<TracesData> FOUR_SPANS = ExportRequests.encoded(Payload.of(Fixtures.traceData(
            Fixtures.span("a", Span.Kind.SERVER), Fixtures.span("b", Span.Kind.SERVER),
            Fixtures.span("c", Span.Kind.SERVER), Fixtures.span("d", Span.Kind.SERVER))));

    private static Map<String, String> series(String outcome) {
        var attributes = new HashMap<>(GatewayMetrics.attributes(EXPORTER, TRACES));
        attributes.put(GatewayMetrics.OUTCOME, outcome);
        return attributes;
    }

    @DisplayName("a partial success splits the items and is one accepted export")
    @Test
    void partialSuccessSplitsItems() {
        new ExporterMetrics(registry, EXPORTER)
                .recordExport(FOUR_SPANS, ExportRequests.size(FOUR_SPANS), 7L, DeliveryResult.partial(3, "too old"));

        assertThat(registry.counterValue(ITEMS, series("accepted"))).isEqualTo(1);
        assertThat(registry.counterValue(ITEMS, series("permanent"))).isEqualTo(3);
        assertThat(registry.durations(DURATION, series("accepted"))).containsExactly(7L);
        assertThat(registry.durations(DURATION, series("permanent"))).isEmpty();
    }

    @DisplayName("a destination that claims more rejections than it was sent items does not uncount any")
    @Test
    void overstatedPartialSuccessIsBounded() {
        new ExporterMetrics(registry, EXPORTER)
                .recordExport(FOUR_SPANS, ExportRequests.size(FOUR_SPANS), 7L, DeliveryResult.partial(9, "all of them"));

        assertThat(registry.counterValue(ITEMS, series("accepted"))).isZero();
        assertThat(registry.counterValue(ITEMS, series("permanent"))).isEqualTo(4);
    }
}
