package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.FIXED64;
import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Exemplar;
import dev.nthings.otlp4j.model.NumberType;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;

/// Reads and writes the message of an [Exemplar].
final class ExemplarCodec {

    private static final int TIME = 2 << 3 | FIXED64;
    private static final int AS_DOUBLE = 3 << 3 | FIXED64;
    private static final int SPAN_ID = 4 << 3 | LENGTH_DELIMITED;
    private static final int TRACE_ID = 5 << 3 | LENGTH_DELIMITED;
    private static final int AS_INT = 6 << 3 | FIXED64;
    private static final int FILTERED_ATTRIBUTES = 7 << 3 | LENGTH_DELIMITED;

    private ExemplarCodec() {}

    /// Reads one, and adds it to `exemplars`. Most points have none, so there is no list until there is one for it.
    static List<Exemplar> read(WireReader in, @Nullable List<Exemplar> exemplars) {
        var result = exemplars == null ? new ArrayList<Exemplar>() : exemplars;
        result.add(read(in));
        return result;
    }

    private static Exemplar read(WireReader in) {
        var filteredAttributes = Attributes.builder();
        var time = 0L;
        var type = NumberType.NONE;
        var bits = 0L;
        var spanId = SpanId.NONE;
        var traceId = TraceId.NONE;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case TIME -> time = in.fixed64();
                case AS_INT -> {
                    type = NumberType.LONG;
                    bits = in.fixed64();
                }
                case AS_DOUBLE -> {
                    type = NumberType.DOUBLE;
                    bits = in.fixed64();
                }
                case SPAN_ID -> spanId = in.spanId();
                case TRACE_ID -> traceId = in.traceId();
                case FILTERED_ATTRIBUTES -> AttributeReader.attribute(in, filteredAttributes);
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new Exemplar(filteredAttributes.build(), time, type, bits, spanId, traceId);
    }

    /// Writes exemplars as a repeated field.
    static void write(WireWriter out, int tag, List<Exemplar> exemplars) {
        for (var i = exemplars.size() - 1; i >= 0; i--) {
            var before = out.size();
            write(out, exemplars.get(i));
            out.message(tag, before);
        }
    }

    private static void write(WireWriter out, Exemplar exemplar) {
        AttributeWriter.attributes(out, FILTERED_ATTRIBUTES, exemplar.filteredAttributes());
        if (exemplar.type() == NumberType.LONG) {
            out.putFixed64(AS_INT, exemplar.bits());
        }
        out.traceId(TRACE_ID, exemplar.traceId());
        out.spanId(SPAN_ID, exemplar.spanId());
        if (exemplar.type() == NumberType.DOUBLE) {
            out.putFixed64(AS_DOUBLE, exemplar.bits());
        }
        out.fixed64(TIME, exemplar.epochNanos());
    }
}
