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
import java.util.OptionalDouble;

/// Maps the data points of metrics, with their exemplars.
final class MetricPointMapper {

    private MetricPointMapper() {}

    static NumberPoint toDomain(NumberDataPoint point) {
        return new NumberPoint(
                CommonMapper.attributes(point.getAttributesList()),
                point.getStartTimeUnixNano(),
                point.getTimeUnixNano(),
                switch (point.getValueCase()) {
                    case AS_INT -> NumberPoint.longValue(point.getAsInt());
                    case AS_DOUBLE -> NumberPoint.doubleValue(point.getAsDouble());
                    case VALUE_NOT_SET -> null;
                },
                Integer.toUnsignedLong(point.getFlags()),
                exemplarsToDomain(point.getExemplarsList()));
    }

    static HistogramPoint toDomain(HistogramDataPoint point) {
        return new HistogramPoint(
                CommonMapper.attributes(point.getAttributesList()),
                point.getStartTimeUnixNano(),
                point.getTimeUnixNano(),
                point.getCount(),
                optional(point.hasSum(), point.getSum()),
                point.getBucketCountsList(),
                point.getExplicitBoundsList(),
                optional(point.hasMin(), point.getMin()),
                optional(point.hasMax(), point.getMax()),
                Integer.toUnsignedLong(point.getFlags()),
                exemplarsToDomain(point.getExemplarsList()));
    }

    static ExponentialHistogramPoint toDomain(ExponentialHistogramDataPoint point) {
        return new ExponentialHistogramPoint(
                CommonMapper.attributes(point.getAttributesList()),
                point.getStartTimeUnixNano(),
                point.getTimeUnixNano(),
                point.getCount(),
                optional(point.hasSum(), point.getSum()),
                point.getScale(),
                point.getZeroCount(),
                toDomain(point.getPositive()),
                toDomain(point.getNegative()),
                optional(point.hasMin(), point.getMin()),
                optional(point.hasMax(), point.getMax()),
                point.getZeroThreshold(),
                Integer.toUnsignedLong(point.getFlags()),
                exemplarsToDomain(point.getExemplarsList()));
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
                Integer.toUnsignedLong(point.getFlags()));
    }

    private static List<Exemplar> exemplarsToDomain(List<io.opentelemetry.proto.metrics.v1.Exemplar> exemplars) {
        return exemplars.isEmpty() ? List.of() : exemplars.stream().map(MetricPointMapper::toDomain).toList();
    }

    private static Exemplar toDomain(io.opentelemetry.proto.metrics.v1.Exemplar exemplar) {
        return new Exemplar(
                CommonMapper.attributes(exemplar.getFilteredAttributesList()),
                exemplar.getTimeUnixNano(),
                switch (exemplar.getValueCase()) {
                    case AS_INT -> NumberPoint.longValue(exemplar.getAsInt());
                    case AS_DOUBLE -> NumberPoint.doubleValue(exemplar.getAsDouble());
                    case VALUE_NOT_SET -> null;
                },
                CommonMapper.hex(exemplar.getSpanId()),
                CommonMapper.hex(exemplar.getTraceId()));
    }

    private static OptionalDouble optional(boolean present, double value) {
        return present ? OptionalDouble.of(value) : OptionalDouble.empty();
    }

    static NumberDataPoint toProto(NumberPoint point) {
        var builder = NumberDataPoint.newBuilder()
                .addAllAttributes(CommonMapper.toKeyValues(point.attributes()))
                .setStartTimeUnixNano(point.startEpochNanos())
                .setTimeUnixNano(point.epochNanos())
                .setFlags((int) point.flags())
                .addAllExemplars(exemplarsToProto(point.exemplars()));
        switch (point.value()) {
            case NumberPoint.LongValue(var value) -> builder.setAsInt(value);
            case NumberPoint.DoubleValue(var value) -> builder.setAsDouble(value);
            case null -> {}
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
                .setFlags((int) point.flags())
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
                .setFlags((int) point.flags())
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
                .setFlags((int) point.flags());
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
        switch (exemplar.value()) {
            case NumberPoint.LongValue(var value) -> builder.setAsInt(value);
            case NumberPoint.DoubleValue(var value) -> builder.setAsDouble(value);
            case null -> {}
        }
        return builder.build();
    }
}
