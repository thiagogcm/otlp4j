package dev.nthings.otlp4j.opentelemetry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.assertj.core.api.Assertions.within;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

final class OpenTelemetryGatewayMetricsTest {

    private static final Map<String, String> IN = Map.of("otlp4j.component", "otlp/in");
    private static final Map<String, String> OUT = Map.of("otlp4j.component", "otlp/out");

    private final InMemoryMetricReader reader = InMemoryMetricReader.create();
    private final SdkMeterProvider provider = SdkMeterProvider.builder().registerMetricReader(reader).build();
    private final OpenTelemetryGatewayMetrics metrics = OpenTelemetryGatewayMetrics.create(provider);

    @AfterEach
    void closeProvider() {
        provider.close();
    }

    private List<MetricData> collect() {
        return List.copyOf(reader.collectAllMetrics());
    }

    private static Attributes component(String id) {
        return Attributes.of(AttributeKey.stringKey("otlp4j.component"), id);
    }

    @Test
    void componentsThatCountUnderOneNameShareAnInstrumentAndKeepTheirSeries() {
        metrics.counter("otlp4j.receiver.request.items", "{item}", "items received", IN).add(3);
        metrics.counter("otlp4j.receiver.request.items", "{item}", "items received", OUT).add(1);
        metrics.counter("otlp4j.receiver.request.items", "{item}", "items received", IN).add(4);

        assertThat(collect()).singleElement().satisfies(metric -> {
            assertThat(metric.getName()).isEqualTo("otlp4j.receiver.request.items");
            assertThat(metric.getUnit()).isEqualTo("{item}");
            assertThat(metric.getDescription()).isEqualTo("items received");
            assertThat(metric.getInstrumentationScopeInfo().getName()).isEqualTo("dev.nthings.otlp4j");
            assertThat(metric.getLongSumData().isMonotonic()).isTrue();
            assertThat(metric.getLongSumData().getPoints())
                    .extracting(LongPointData::getAttributes, LongPointData::getValue)
                    .containsExactlyInAnyOrder(
                            tuple(component("otlp/in"), 7L),
                            tuple(component("otlp/out"), 1L));
        });
    }

    @Test
    void durationsAreReportedInSecondsAndResolveBothAQueueAdmissionAndASlowExport() {
        var duration = metrics.durationHistogram("otlp4j.exporter.export.duration", "export time", OUT);
        duration.record(Duration.ofNanos(700_000).toNanos());
        duration.record(Duration.ofMillis(3).toNanos());
        duration.record(Duration.ofSeconds(20).toNanos());

        assertThat(collect()).singleElement().satisfies(metric -> {
            assertThat(metric.getUnit()).isEqualTo("s");
            assertThat(metric.getHistogramData().getPoints()).singleElement().satisfies(point -> {
                assertThat(point.getAttributes()).isEqualTo(component("otlp/out"));
                assertThat(point.getCount()).isEqualTo(3);
                assertThat(point.getSum()).isCloseTo(20.0037, within(1e-9));
                assertThat(point.getCounts()).filteredOn(count -> count > 0).containsExactly(1L, 1L, 1L);
                assertThat(point.getCounts().getLast()).isZero();
            });
        });
    }

    @Test
    void aGaugeIsSampledAtCollectionUntilItsComponentStops() {
        var inBytes = new AtomicLong(10);
        var in = metrics.gauge("otlp4j.exporter.queue.bytes", "By", "queued", IN, inBytes::get);
        var out = metrics.gauge("otlp4j.exporter.queue.bytes", "By", "queued", OUT, () -> 5);
        inBytes.set(20);

        assertThat(collect()).singleElement().satisfies(metric ->
                assertThat(metric.getLongGaugeData().getPoints())
                        .extracting(LongPointData::getAttributes, LongPointData::getValue)
                        .containsExactlyInAnyOrder(
                                tuple(component("otlp/in"), 20L),
                                tuple(component("otlp/out"), 5L)));

        in.close();
        in.close();
        assertThat(collect()).singleElement().satisfies(metric ->
                assertThat(metric.getLongGaugeData().getPoints())
                        .extracting(LongPointData::getAttributes)
                        .containsExactly(component("otlp/out")));
        out.close();
        assertThat(collect()).isEmpty();
    }
}
