package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.RequestMapper.METRICS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.ExponentialHistogramPoint;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.testing.Fixtures;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.metrics.v1.Histogram;
import io.opentelemetry.proto.metrics.v1.HistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.ResourceMetrics;
import io.opentelemetry.proto.metrics.v1.ScopeMetrics;
import java.util.List;
import java.util.OptionalDouble;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// White-box unit tests for mapper behaviour that the round-trip properties cannot express.
@DisplayName("Mapper edge cases")
class MapperEdgeCaseTest {

    @DisplayName("ExponentialHistogram bucket offset survives round-trip with empty counts")
    @Test
    void exponentialHistogramBucketOffsetSurvivesRoundTripWhenCountsAreEmpty() {
        var point = new ExponentialHistogramPoint(
                Attributes.empty(),
                0L,
                0L,
                0L,
                OptionalDouble.empty(),
                0,
                0L,
                new ExponentialHistogramPoint.Buckets(7, List.of()),
                new ExponentialHistogramPoint.Buckets(-3, List.of()),
                OptionalDouble.empty(),
                OptionalDouble.empty(),
                0.0,
                0L,
                List.of());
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
        assertThat(roundTripped.hasData()).isFalse();
    }
}
