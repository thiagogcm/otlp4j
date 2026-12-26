package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireMapper.METRICS;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.metrics.v1.Histogram;
import io.opentelemetry.proto.metrics.v1.HistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.Metric;
import io.opentelemetry.proto.metrics.v1.ResourceMetrics;
import io.opentelemetry.proto.metrics.v1.ScopeMetrics;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Codec edge cases")
class CodecEdgeCaseTest {

    @DisplayName("A malformed inbound histogram point (buckets != bounds + 1) is rejected on decode")
    @Test
    void aMalformedHistogramWirePointIsRejectedOnDecode() {
        // 2 bucket counts with 0 explicit bounds violates the buckets == bounds + 1 invariant.
        var request = ExportMetricsServiceRequest.newBuilder()
                .addResourceMetrics(ResourceMetrics.newBuilder()
                        .addScopeMetrics(ScopeMetrics.newBuilder()
                                .addMetrics(Metric.newBuilder()
                                        .setName("bad.histogram")
                                        .setHistogram(Histogram.newBuilder()
                                                .addDataPoints(HistogramDataPoint.newBuilder()
                                                        .addBucketCounts(1L)
                                                        .addBucketCounts(2L))))))
                .build();

        assertThatThrownBy(() -> METRICS.toDomain(request))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
