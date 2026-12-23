package dev.nthings.otlp4j.codec;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Parser;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.MetricsData;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.metrics.v1.AggregationTemporality;
import io.opentelemetry.proto.metrics.v1.ExponentialHistogram;
import io.opentelemetry.proto.metrics.v1.Gauge;
import io.opentelemetry.proto.metrics.v1.Histogram;
import io.opentelemetry.proto.metrics.v1.ResourceMetrics;
import io.opentelemetry.proto.metrics.v1.ScopeMetrics;
import io.opentelemetry.proto.metrics.v1.Sum;
import io.opentelemetry.proto.metrics.v1.Summary;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

final class MetricsMapper implements RequestMapper<MetricsData, ExportMetricsServiceRequest> {

    @Override
    public SignalDescriptor<MetricsData> signal() {
        return SignalDescriptor.METRICS;
    }

    @Override
    public Parser<ExportMetricsServiceRequest> parser() {
        return ExportMetricsServiceRequest.parser();
    }

    @Override
    public Descriptor type() {
        return ExportMetricsServiceRequest.getDescriptor();
    }

    @Override
    public boolean concatenates() {
        return true;
    }

    @Override
    public long itemCount(ExportMetricsServiceRequest request) {
        long count = 0;
        for (var rm : request.getResourceMetricsList()) {
            for (var sm : rm.getScopeMetricsList()) {
                for (var metric : sm.getMetricsList()) {
                    count += dataPointCount(metric);
                }
            }
        }
        return count;
    }

    @Override
    public List<Attributes> resourceAttributes(ExportMetricsServiceRequest request) {
        return request.getResourceMetricsList().stream()
                .map(rm -> CommonMapper.attributes(rm.getResource().getAttributesList()))
                .toList();
    }

    private static long dataPointCount(io.opentelemetry.proto.metrics.v1.Metric metric) {
        return switch (metric.getDataCase()) {
            case GAUGE -> metric.getGauge().getDataPointsCount();
            case SUM -> metric.getSum().getDataPointsCount();
            case HISTOGRAM -> metric.getHistogram().getDataPointsCount();
            case EXPONENTIAL_HISTOGRAM -> metric.getExponentialHistogram().getDataPointsCount();
            case SUMMARY -> metric.getSummary().getDataPointsCount();
            case DATA_NOT_SET -> 0L;
        };
    }

    @Override
    public MetricsData toDomain(ExportMetricsServiceRequest request) {
        var resourceMetrics =
                new ArrayList<MetricsData.ResourceMetrics>(request.getResourceMetricsCount());
        for (var rm : request.getResourceMetricsList()) {
            resourceMetrics.add(toDomain(rm));
        }
        return new MetricsData(resourceMetrics);
    }

    private static MetricsData.ResourceMetrics toDomain(ResourceMetrics rm) {
        var scopeMetrics = new ArrayList<MetricsData.ScopeMetrics>(rm.getScopeMetricsCount());
        for (var sm : rm.getScopeMetricsList()) {
            scopeMetrics.add(toDomain(sm));
        }
        return new MetricsData.ResourceMetrics(
                CommonMapper.resource(rm.getResource()), rm.getSchemaUrl(), scopeMetrics);
    }

    private static MetricsData.ScopeMetrics toDomain(ScopeMetrics sm) {
        var metrics = new ArrayList<Metric>(sm.getMetricsCount());
        for (var metric : sm.getMetricsList()) {
            metrics.add(toDomain(metric));
        }
        return new MetricsData.ScopeMetrics(
                CommonMapper.scope(sm.getScope()), sm.getSchemaUrl(), metrics);
    }

    private static Metric toDomain(io.opentelemetry.proto.metrics.v1.Metric metric) {
        return new Metric(
                metric.getName(),
                metric.getDescription(),
                metric.getUnit(),
                dataToDomain(metric),
                CommonMapper.attributes(metric.getMetadataList()));
    }

    private static Metric.Data dataToDomain(io.opentelemetry.proto.metrics.v1.Metric metric) {
        return switch (metric.getDataCase()) {
            case GAUGE -> new Metric.Gauge(points(metric.getGauge().getDataPointsList(), MetricPointMapper::toDomain));
            case SUM -> {
                var sum = metric.getSum();
                yield new Metric.Sum(
                        points(sum.getDataPointsList(), MetricPointMapper::toDomain),
                        temporality(sum.getAggregationTemporalityValue()),
                        sum.getIsMonotonic());
            }
            case HISTOGRAM -> {
                var histogram = metric.getHistogram();
                yield new Metric.Histogram(
                        points(histogram.getDataPointsList(), MetricPointMapper::toDomain),
                        temporality(histogram.getAggregationTemporalityValue()));
            }
            case EXPONENTIAL_HISTOGRAM -> {
                var histogram = metric.getExponentialHistogram();
                yield new Metric.ExponentialHistogram(
                        points(histogram.getDataPointsList(), MetricPointMapper::toDomain),
                        temporality(histogram.getAggregationTemporalityValue()));
            }
            case SUMMARY ->
                new Metric.Summary(points(metric.getSummary().getDataPointsList(), MetricPointMapper::toDomain));
            case DATA_NOT_SET -> Metric.noData();
        };
    }

    private static <P, Q> List<Q> points(List<P> points, Function<P, Q> mapper) {
        return points.stream().map(mapper).toList();
    }

    private static Metric.AggregationTemporality temporality(int number) {
        return Metric.AggregationTemporality.fromNumber(number);
    }

    @Override
    public ExportMetricsServiceRequest toProto(MetricsData metrics) {
        var request = ExportMetricsServiceRequest.newBuilder();
        for (var rm : metrics.resourceMetrics()) {
            request.addResourceMetrics(toProto(rm));
        }
        return request.build();
    }

    private static ResourceMetrics toProto(MetricsData.ResourceMetrics rm) {
        var builder = ResourceMetrics.newBuilder()
                .setResource(CommonMapper.toProtoResource(rm.resource()))
                .setSchemaUrl(rm.schemaUrl());
        for (var sm : rm.scopeMetrics()) {
            builder.addScopeMetrics(toProto(sm));
        }
        return builder.build();
    }

    private static ScopeMetrics toProto(MetricsData.ScopeMetrics sm) {
        var builder = ScopeMetrics.newBuilder()
                .setScope(CommonMapper.toProtoScope(sm.scope()))
                .setSchemaUrl(sm.schemaUrl());
        for (var metric : sm.metrics()) {
            builder.addMetrics(toProto(metric));
        }
        return builder.build();
    }

    private static io.opentelemetry.proto.metrics.v1.Metric toProto(Metric metric) {
        var builder = io.opentelemetry.proto.metrics.v1.Metric.newBuilder()
                .setName(metric.name())
                .setDescription(metric.description())
                .setUnit(metric.unit())
                .addAllMetadata(CommonMapper.toKeyValues(metric.metadata()));
        switch (metric.data()) {
            case Metric.Gauge gauge -> builder.setGauge(Gauge.newBuilder()
                    .addAllDataPoints(points(gauge.points(), MetricPointMapper::toProto)));
            case Metric.Sum sum -> builder.setSum(Sum.newBuilder()
                    .addAllDataPoints(points(sum.points(), MetricPointMapper::toProto))
                    .setAggregationTemporality(temporality(sum.temporality()))
                    .setIsMonotonic(sum.monotonic()));
            case Metric.Histogram histogram -> builder.setHistogram(Histogram.newBuilder()
                    .addAllDataPoints(points(histogram.points(), MetricPointMapper::toProto))
                    .setAggregationTemporality(temporality(histogram.temporality())));
            case Metric.ExponentialHistogram histogram -> builder.setExponentialHistogram(
                    ExponentialHistogram.newBuilder()
                            .addAllDataPoints(points(histogram.points(), MetricPointMapper::toProto))
                            .setAggregationTemporality(temporality(histogram.temporality())));
            case Metric.Summary summary -> builder.setSummary(Summary.newBuilder()
                    .addAllDataPoints(points(summary.points(), MetricPointMapper::toProto)));
            case Metric.NoData _ -> {}
        }
        return builder.build();
    }

    private static AggregationTemporality temporality(Metric.AggregationTemporality temporality) {
        return AggregationTemporality.forNumber(temporality.number());
    }
}
