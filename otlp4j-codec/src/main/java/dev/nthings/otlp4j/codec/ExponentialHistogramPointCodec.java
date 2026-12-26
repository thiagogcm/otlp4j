package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.FIXED64;
import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Exemplar;
import dev.nthings.otlp4j.model.ExponentialHistogramPoint;
import dev.nthings.otlp4j.model.ExponentialHistogramPoint.Buckets;
import dev.nthings.otlp4j.model.LongValues;
import java.util.List;

/// Reads and writes the message of an [ExponentialHistogramPoint].
final class ExponentialHistogramPointCodec {

    private static final int ATTRIBUTES = 1 << 3 | LENGTH_DELIMITED;
    private static final int START_TIME = 2 << 3 | FIXED64;
    private static final int TIME = 3 << 3 | FIXED64;
    private static final int COUNT = 4 << 3 | FIXED64;
    private static final int SUM = 5 << 3 | FIXED64;
    private static final int SCALE = 6 << 3 | VARINT;
    private static final int ZERO_COUNT = 7 << 3 | FIXED64;
    private static final int POSITIVE = 8 << 3 | LENGTH_DELIMITED;
    private static final int NEGATIVE = 9 << 3 | LENGTH_DELIMITED;
    private static final int FLAGS = 10 << 3 | VARINT;
    private static final int EXEMPLARS = 11 << 3 | LENGTH_DELIMITED;
    private static final int MIN = 12 << 3 | FIXED64;
    private static final int MAX = 13 << 3 | FIXED64;
    private static final int ZERO_THRESHOLD = 14 << 3 | FIXED64;

    private static final int BUCKETS_OFFSET = 1 << 3 | VARINT;
    private static final int BUCKETS_COUNT = 2 << 3 | VARINT;
    private static final int BUCKETS_COUNTS = 2 << 3 | LENGTH_DELIMITED;

    private ExponentialHistogramPointCodec() {}

    static ExponentialHistogramPoint read(WireReader in) {
        var point = ExponentialHistogramPoint.builder();
        var attributes = Attributes.builder();
        List<Exemplar> exemplars = null;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case ATTRIBUTES -> AttributeReader.attribute(in, attributes);
                case START_TIME -> point.startEpochNanos(in.fixed64());
                case TIME -> point.epochNanos(in.fixed64());
                case COUNT -> point.count(in.fixed64());
                case SUM -> point.sum(in.float64());
                case SCALE -> point.scale(in.zigZag32());
                case ZERO_COUNT -> point.zeroCount(in.fixed64());
                case POSITIVE -> point.positive(readBuckets(in));
                case NEGATIVE -> point.negative(readBuckets(in));
                case FLAGS -> point.flags(in.varint32());
                case EXEMPLARS -> exemplars = ExemplarCodec.read(in, exemplars);
                case MIN -> point.min(in.float64());
                case MAX -> point.max(in.float64());
                case ZERO_THRESHOLD -> point.zeroThreshold(in.float64());
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return point
                .attributes(attributes.build())
                .exemplars(exemplars == null ? List.of() : exemplars)
                .build();
    }

    private static Buckets readBuckets(WireReader in) {
        var offset = 0;
        LongValues.Builder counts = null;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case BUCKETS_OFFSET -> offset = in.zigZag32();
                case BUCKETS_COUNT, BUCKETS_COUNTS -> counts = in.varints(tag, counts);
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return offset == 0 && counts == null
                ? Buckets.EMPTY
                : new Buckets(offset, counts == null ? LongValues.of() : counts.build());
    }

    static void write(WireWriter out, ExponentialHistogramPoint point) {
        out.float64(ZERO_THRESHOLD, point.zeroThreshold());
        point.max().ifPresent(max -> out.putFloat64(MAX, max));
        point.min().ifPresent(min -> out.putFloat64(MIN, min));
        ExemplarCodec.write(out, EXEMPLARS, point.exemplars());
        out.uint32(FLAGS, point.flags());
        write(out, NEGATIVE, point.negative());
        write(out, POSITIVE, point.positive());
        out.fixed64(ZERO_COUNT, point.zeroCount());
        out.zigZag32(SCALE, point.scale());
        point.sum().ifPresent(sum -> out.putFloat64(SUM, sum));
        out.fixed64(COUNT, point.count());
        out.fixed64(TIME, point.epochNanos());
        out.fixed64(START_TIME, point.startEpochNanos());
        AttributeWriter.attributes(out, ATTRIBUTES, point.attributes());
    }

    private static void write(WireWriter out, int tag, Buckets buckets) {
        var before = out.size();
        out.varints(BUCKETS_COUNTS, buckets.bucketCounts());
        out.zigZag32(BUCKETS_OFFSET, buckets.offset());
        out.message(tag, before);
    }
}
