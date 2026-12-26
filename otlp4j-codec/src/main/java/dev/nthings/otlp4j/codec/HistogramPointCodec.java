package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.FIXED64;
import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.DoubleValues;
import dev.nthings.otlp4j.model.Exemplar;
import dev.nthings.otlp4j.model.HistogramPoint;
import dev.nthings.otlp4j.model.LongValues;
import java.util.List;

/// Reads and writes the message of a [HistogramPoint].
final class HistogramPointCodec {

    private static final int START_TIME = 2 << 3 | FIXED64;
    private static final int TIME = 3 << 3 | FIXED64;
    private static final int COUNT = 4 << 3 | FIXED64;
    private static final int SUM = 5 << 3 | FIXED64;
    private static final int BUCKET_COUNT = 6 << 3 | FIXED64;
    private static final int BUCKET_COUNTS = 6 << 3 | LENGTH_DELIMITED;
    private static final int EXPLICIT_BOUND = 7 << 3 | FIXED64;
    private static final int EXPLICIT_BOUNDS = 7 << 3 | LENGTH_DELIMITED;
    private static final int EXEMPLARS = 8 << 3 | LENGTH_DELIMITED;
    private static final int ATTRIBUTES = 9 << 3 | LENGTH_DELIMITED;
    private static final int FLAGS = 10 << 3 | VARINT;
    private static final int MIN = 11 << 3 | FIXED64;
    private static final int MAX = 12 << 3 | FIXED64;

    private HistogramPointCodec() {}

    static HistogramPoint read(WireReader in) {
        var point = HistogramPoint.builder();
        var attributes = Attributes.builder();
        LongValues.Builder bucketCounts = null;
        DoubleValues.Builder explicitBounds = null;
        List<Exemplar> exemplars = null;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case START_TIME -> point.startEpochNanos(in.fixed64());
                case TIME -> point.epochNanos(in.fixed64());
                case COUNT -> point.count(in.fixed64());
                case SUM -> point.sum(in.float64());
                case BUCKET_COUNT, BUCKET_COUNTS -> bucketCounts = in.fixed64s(tag, bucketCounts);
                case EXPLICIT_BOUND, EXPLICIT_BOUNDS -> explicitBounds = in.float64s(tag, explicitBounds);
                case EXEMPLARS -> exemplars = ExemplarCodec.read(in, exemplars);
                case ATTRIBUTES -> AttributeReader.attribute(in, attributes);
                case FLAGS -> point.flags(in.varint32());
                case MIN -> point.min(in.float64());
                case MAX -> point.max(in.float64());
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return point
                .attributes(attributes.build())
                .bucketCounts(bucketCounts == null ? LongValues.of() : bucketCounts.build())
                .explicitBounds(explicitBounds == null ? DoubleValues.of() : explicitBounds.build())
                .exemplars(exemplars == null ? List.of() : exemplars)
                .build();
    }

    static void write(WireWriter out, HistogramPoint point) {
        point.max().ifPresent(max -> out.putFloat64(MAX, max));
        point.min().ifPresent(min -> out.putFloat64(MIN, min));
        out.uint32(FLAGS, point.flags());
        AttributeWriter.attributes(out, ATTRIBUTES, point.attributes());
        ExemplarCodec.write(out, EXEMPLARS, point.exemplars());
        out.float64s(EXPLICIT_BOUNDS, point.explicitBounds());
        out.fixed64s(BUCKET_COUNTS, point.bucketCounts());
        point.sum().ifPresent(sum -> out.putFloat64(SUM, sum));
        out.fixed64(COUNT, point.count());
        out.fixed64(TIME, point.epochNanos());
        out.fixed64(START_TIME, point.startEpochNanos());
    }
}
