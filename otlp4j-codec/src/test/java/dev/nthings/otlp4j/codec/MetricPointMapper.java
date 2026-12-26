package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.model.Exemplar;
import dev.nthings.otlp4j.model.ExponentialHistogramPoint;
import dev.nthings.otlp4j.model.HistogramPoint;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.SummaryPoint;
import io.opentelemetry.proto.metrics.v1.ExponentialHistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.HistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.NumberDataPoint;
import io.opentelemetry.proto.metrics.v1.SummaryDataPoint;
import java.util.List;

/// Maps the data points of metrics, with their exemplars.
final class MetricPointMapper {

    private MetricPointMapper() {}

    static NumberPoint toDomain(NumberDataPoint point) {
        var builder = NumberPoint.builder()
                .attributes(CommonMapper.attributes(point.getAttributesList()))
                .startEpochNanos(point.getStartTimeUnixNano())
                .epochNanos(point.getTimeUnixNano())
                .flags(point.getFlags())
                .exemplars(exemplarsToDomain(point.getExemplarsList()));
        switch (point.getValueCase()) {
            case AS_INT -> builder.longValue(point.getAsInt());
            case AS_DOUBLE -> builder.doubleValue(point.getAsDouble());
            case VALUE_NOT_SET -> {}
        }
        return builder.build();
    }

    static HistogramPoint toDomain(HistogramDataPoint point) {
        var builder = HistogramPoint.builder()
                .attributes(CommonMapper.attributes(point.getAttributesList()))
                .startEpochNanos(point.getStartTimeUnixNano())
                .epochNanos(point.getTimeUnixNano())
                .count(point.getCount())
                .bucketCounts(point.getBucketCountsList())
                .explicitBounds(point.getExplicitBoundsList())
                .flags(point.getFlags())
                .exemplars(exemplarsToDomain(point.getExemplarsList()));
        if (point.hasSum()) {
            builder.sum(point.getSum());
        }
        if (point.hasMin()) {
            builder.min(point.getMin());
        }
        if (point.hasMax()) {
            builder.max(point.getMax());
        }
        return builder.build();
    }

    static ExponentialHistogramPoint toDomain(ExponentialHistogramDataPoint point) {
        var builder = ExponentialHistogramPoint.builder()
                .attributes(CommonMapper.attributes(point.getAttributesList()))
                .startEpochNanos(point.getStartTimeUnixNano())
                .epochNanos(point.getTimeUnixNano())
                .count(point.getCount())
                .scale(point.getScale())
                .zeroCount(point.getZeroCount())
                .positive(toDomain(point.getPositive()))
                .negative(toDomain(point.getNegative()))
                .zeroThreshold(point.getZeroThreshold())
                .flags(point.getFlags())
                .exemplars(exemplarsToDomain(point.getExemplarsList()));
        if (point.hasSum()) {
            builder.sum(point.getSum());
        }
        if (point.hasMin()) {
            builder.min(point.getMin());
        }
        if (point.hasMax()) {
            builder.max(point.getMax());
        }
        return builder.build();
    }

    private static ExponentialHistogramPoint.Buckets toDomain(ExponentialHistogramDataPoint.Buckets buckets) {
        return new ExponentialHistogramPoint.Buckets(buckets.getOffset(), buckets.getBucketCountsList());
    }

    static SummaryPoint toDomain(SummaryDataPoint point) {
        return new SummaryPoint(
                CommonMapper.attributes(point.getAttributesList()),
                point.getStartTimeUnixNano(),
                point.getTimeUnixNano(),
                point.getCount(),
                point.getSum(),
                point.getQuantileValuesList().stream()
                        .map(value -> new SummaryPoint.Quantile(value.getQuantile(), value.getValue()))
                        .toList(),
                point.getFlags());
    }

    private static List<Exemplar> exemplarsToDomain(List<io.opentelemetry.proto.metrics.v1.Exemplar> exemplars) {
        return exemplars.isEmpty() ? List.of() : exemplars.stream().map(MetricPointMapper::toDomain).toList();
    }

    private static Exemplar toDomain(io.opentelemetry.proto.metrics.v1.Exemplar exemplar) {
        var builder = Exemplar.builder()
                .filteredAttributes(CommonMapper.attributes(exemplar.getFilteredAttributesList()))
                .epochNanos(exemplar.getTimeUnixNano())
                .spanId(CommonMapper.spanId(exemplar.getSpanId()))
                .traceId(CommonMapper.traceId(exemplar.getTraceId()));
        switch (exemplar.getValueCase()) {
            case AS_INT -> builder.longValue(exemplar.getAsInt());
            case AS_DOUBLE -> builder.doubleValue(exemplar.getAsDouble());
            case VALUE_NOT_SET -> {}
        }
        return builder.build();
    }

    static NumberDataPoint toProto(NumberPoint point) {
        var builder = NumberDataPoint.newBuilder()
                .addAllAttributes(CommonMapper.toKeyValues(point.attributes()))
                .setStartTimeUnixNano(point.startEpochNanos())
                .setTimeUnixNano(point.epochNanos())
                .setFlags(point.flags())
                .addAllExemplars(exemplarsToProto(point.exemplars()));
        switch (point.type()) {
            case LONG -> builder.setAsInt(point.longValue());
            case DOUBLE -> builder.setAsDouble(point.doubleValue());
            case NONE -> {}
        }
        return builder.build();
    }

    static HistogramDataPoint toProto(HistogramPoint point) {
        var builder = HistogramDataPoint.newBuilder()
                .addAllAttributes(CommonMapper.toKeyValues(point.attributes()))
                .setStartTimeUnixNano(point.startEpochNanos())
                .setTimeUnixNano(point.epochNanos())
                .setCount(point.count())
                .addAllBucketCounts(point.bucketCounts())
                .addAllExplicitBounds(point.explicitBounds())
                .setFlags(point.flags())
                .addAllExemplars(exemplarsToProto(point.exemplars()));
        point.sum().ifPresent(builder::setSum);
        point.min().ifPresent(builder::setMin);
        point.max().ifPresent(builder::setMax);
        return builder.build();
    }

    static ExponentialHistogramDataPoint toProto(ExponentialHistogramPoint point) {
        var builder = ExponentialHistogramDataPoint.newBuilder()
                .addAllAttributes(CommonMapper.toKeyValues(point.attributes()))
                .setStartTimeUnixNano(point.startEpochNanos())
                .setTimeUnixNano(point.epochNanos())
                .setCount(point.count())
                .setScale(point.scale())
                .setZeroCount(point.zeroCount())
                .setPositive(toProto(point.positive()))
                .setNegative(toProto(point.negative()))
                .setZeroThreshold(point.zeroThreshold())
                .setFlags(point.flags())
                .addAllExemplars(exemplarsToProto(point.exemplars()));
        point.sum().ifPresent(builder::setSum);
        point.min().ifPresent(builder::setMin);
        point.max().ifPresent(builder::setMax);
        return builder.build();
    }

    private static ExponentialHistogramDataPoint.Buckets toProto(ExponentialHistogramPoint.Buckets buckets) {
        return ExponentialHistogramDataPoint.Buckets.newBuilder()
                .setOffset(buckets.offset())
                .addAllBucketCounts(buckets.bucketCounts())
                .build();
    }

    static SummaryDataPoint toProto(SummaryPoint point) {
        var builder = SummaryDataPoint.newBuilder()
                .addAllAttributes(CommonMapper.toKeyValues(point.attributes()))
                .setStartTimeUnixNano(point.startEpochNanos())
                .setTimeUnixNano(point.epochNanos())
                .setCount(point.count())
                .setSum(point.sum())
                .setFlags(point.flags());
        for (var quantile : point.quantileValues()) {
            builder.addQuantileValues(SummaryDataPoint.ValueAtQuantile.newBuilder()
                    .setQuantile(quantile.quantile())
                    .setValue(quantile.value()));
        }
        return builder.build();
    }

    private static List<io.opentelemetry.proto.metrics.v1.Exemplar> exemplarsToProto(List<Exemplar> exemplars) {
        return exemplars.isEmpty() ? List.of() : exemplars.stream().map(MetricPointMapper::toProto).toList();
    }

    private static io.opentelemetry.proto.metrics.v1.Exemplar toProto(Exemplar exemplar) {
        var builder = io.opentelemetry.proto.metrics.v1.Exemplar.newBuilder()
                .addAllFilteredAttributes(CommonMapper.toKeyValues(exemplar.filteredAttributes()))
                .setTimeUnixNano(exemplar.epochNanos())
                .setSpanId(CommonMapper.bytes(exemplar.spanId()))
                .setTraceId(CommonMapper.bytes(exemplar.traceId()));
        switch (exemplar.type()) {
            case LONG -> builder.setAsInt(exemplar.longValue());
            case DOUBLE -> builder.setAsDouble(exemplar.doubleValue());
            case NONE -> {}
        }
        return builder.build();
    }
}
