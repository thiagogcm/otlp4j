package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.FIXED64;
import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Exemplar;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.NumberType;
import java.util.List;

/// Reads and writes the message of a [NumberPoint].
final class NumberPointCodec {

    private static final int START_TIME = 2 << 3 | FIXED64;
    private static final int TIME = 3 << 3 | FIXED64;
    private static final int AS_DOUBLE = 4 << 3 | FIXED64;
    private static final int EXEMPLARS = 5 << 3 | LENGTH_DELIMITED;
    private static final int AS_INT = 6 << 3 | FIXED64;
    private static final int ATTRIBUTES = 7 << 3 | LENGTH_DELIMITED;
    private static final int FLAGS = 8 << 3 | VARINT;

    private NumberPointCodec() {}

    static NumberPoint read(WireReader in) {
        var attributes = Attributes.builder();
        var startTime = 0L;
        var time = 0L;
        var type = NumberType.NONE;
        var bits = 0L;
        var flags = 0;
        List<Exemplar> exemplars = null;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case START_TIME -> startTime = in.fixed64();
                case TIME -> time = in.fixed64();
                case AS_INT -> {
                    type = NumberType.LONG;
                    bits = in.fixed64();
                }
                case AS_DOUBLE -> {
                    type = NumberType.DOUBLE;
                    bits = in.fixed64();
                }
                case ATTRIBUTES -> AttributeReader.attribute(in, attributes);
                case FLAGS -> flags = in.varint32();
                case EXEMPLARS -> exemplars = ExemplarCodec.read(in, exemplars);
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new NumberPoint(
                attributes.build(), startTime, time, type, bits, flags, exemplars == null ? List.of() : exemplars);
    }

    static void write(WireWriter out, NumberPoint point) {
        out.uint32(FLAGS, point.flags());
        AttributeWriter.attributes(out, ATTRIBUTES, point.attributes());
        if (point.type() == NumberType.LONG) {
            out.putFixed64(AS_INT, point.bits());
        }
        ExemplarCodec.write(out, EXEMPLARS, point.exemplars());
        if (point.type() == NumberType.DOUBLE) {
            out.putFixed64(AS_DOUBLE, point.bits());
        }
        out.fixed64(TIME, point.epochNanos());
        out.fixed64(START_TIME, point.startEpochNanos());
    }
}
