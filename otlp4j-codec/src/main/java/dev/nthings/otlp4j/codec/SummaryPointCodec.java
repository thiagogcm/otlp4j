package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.FIXED64;
import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SummaryPoint;
import java.util.ArrayList;

/// Reads and writes the message of a [SummaryPoint].
final class SummaryPointCodec {

    private static final int START_TIME = 2 << 3 | FIXED64;
    private static final int TIME = 3 << 3 | FIXED64;
    private static final int COUNT = 4 << 3 | FIXED64;
    private static final int SUM = 5 << 3 | FIXED64;
    private static final int QUANTILE_VALUES = 6 << 3 | LENGTH_DELIMITED;
    private static final int ATTRIBUTES = 7 << 3 | LENGTH_DELIMITED;
    private static final int FLAGS = 8 << 3 | VARINT;

    private static final int QUANTILE = 1 << 3 | FIXED64;
    private static final int VALUE = 2 << 3 | FIXED64;

    private SummaryPointCodec() {}

    static SummaryPoint read(WireReader in) {
        var attributes = Attributes.builder();
        var startTime = 0L;
        var time = 0L;
        var count = 0L;
        var sum = 0.0;
        var quantileValues = new ArrayList<SummaryPoint.Quantile>();
        var flags = 0;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case START_TIME -> startTime = in.fixed64();
                case TIME -> time = in.fixed64();
                case COUNT -> count = in.fixed64();
                case SUM -> sum = in.float64();
                case QUANTILE_VALUES -> quantileValues.add(readQuantile(in));
                case ATTRIBUTES -> AttributeReader.attribute(in, attributes);
                case FLAGS -> flags = in.varint32();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new SummaryPoint(attributes.build(), startTime, time, count, sum, quantileValues, flags);
    }

    private static SummaryPoint.Quantile readQuantile(WireReader in) {
        var quantile = 0.0;
        var value = 0.0;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case QUANTILE -> quantile = in.float64();
                case VALUE -> value = in.float64();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new SummaryPoint.Quantile(quantile, value);
    }

    static void write(WireWriter out, SummaryPoint point) {
        out.uint32(FLAGS, point.flags());
        AttributeWriter.attributes(out, ATTRIBUTES, point.attributes());
        for (var i = point.quantileValues().size() - 1; i >= 0; i--) {
            var before = out.size();
            out.float64(VALUE, point.quantileValues().get(i).value());
            out.float64(QUANTILE, point.quantileValues().get(i).quantile());
            out.message(QUANTILE_VALUES, before);
        }
        out.float64(SUM, point.sum());
        out.fixed64(COUNT, point.count());
        out.fixed64(TIME, point.epochNanos());
        out.fixed64(START_TIME, point.startEpochNanos());
    }
}
