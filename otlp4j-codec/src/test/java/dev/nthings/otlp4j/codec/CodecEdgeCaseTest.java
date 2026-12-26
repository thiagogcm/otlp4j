package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireMapper.METRICS;
import static dev.nthings.otlp4j.codec.WireMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.model.ExponentialHistogramPoint;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.metrics.v1.Histogram;
import io.opentelemetry.proto.metrics.v1.HistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.ResourceMetrics;
import io.opentelemetry.proto.metrics.v1.ScopeMetrics;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Codec edge cases")
class CodecEdgeCaseTest {

    @DisplayName("ExponentialHistogram bucket offset survives round-trip with empty counts")
    @Test
    void exponentialHistogramBucketOffsetSurvivesRoundTripWhenCountsAreEmpty() {
        var point = ExponentialHistogramPoint.builder()
                .positive(new ExponentialHistogramPoint.Buckets(7, List.of()))
                .negative(new ExponentialHistogramPoint.Buckets(-3, List.of()))
                .build();
        var sent = Fixtures.metricsData(Metric.builder()
                .name("exp.histogram")
                .data(new Metric.ExponentialHistogram(
                        List.of(point), Metric.AggregationTemporality.DELTA))
                .build());

        var roundTripped = METRICS.toDomain(METRICS.toProto(sent));

        assertThat(roundTripped).isEqualTo(sent);
    }

    @DisplayName("A malformed inbound histogram point (buckets != bounds + 1) is rejected on decode")
    @Test
    void aMalformedHistogramWirePointIsRejectedOnDecode() {
        // 2 bucket counts with 0 explicit bounds violates the buckets == bounds + 1 invariant.
        var request = ExportMetricsServiceRequest.newBuilder()
                .addResourceMetrics(ResourceMetrics.newBuilder()
                        .addScopeMetrics(ScopeMetrics.newBuilder()
                                .addMetrics(io.opentelemetry.proto.metrics.v1.Metric.newBuilder()
                                        .setName("bad.histogram")
                                        .setHistogram(Histogram.newBuilder()
                                                .addDataPoints(HistogramDataPoint.newBuilder()
                                                        .addBucketCounts(1L)
                                                        .addBucketCounts(2L))))))
                .build();

        assertThatThrownBy(() -> METRICS.toDomain(request))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @DisplayName("Metric with no data maps back to the empty NoData form")
    @Test
    void aMetricWithNoDataMapsBackToNoData() {
        var sent = Fixtures.metricsData(Metric.builder().name("placeholder.metric").build());

        var roundTripped = METRICS.toDomain(METRICS.toProto(sent)).metrics().getFirst();

        assertThat(roundTripped.name()).isEqualTo("placeholder.metric");
        assertThat(roundTripped.data()).isEqualTo(Metric.noData());
    }

    @DisplayName("Span flags at max unsigned 32-bit value round-trip exactly")
    @Test
    void spanFlagsAtMaxUnsignedIntRoundTrip() {
        var sent = Fixtures.span("op", Span.Kind.INTERNAL).toBuilder().flags(0xFFFFFFFF).build();

        var received = TRACES.toDomain(TRACES.toProto(Fixtures.traceData(sent))).spans().getFirst();

        assertThat(received.flags()).isEqualTo(0xFFFFFFFF);
    }
}
