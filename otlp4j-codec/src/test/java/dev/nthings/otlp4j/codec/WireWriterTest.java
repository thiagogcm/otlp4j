package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.CodedOutputStream;
import dev.nthings.otlp4j.model.DoubleValues;
import dev.nthings.otlp4j.model.LongValues;
import dev.nthings.otlp4j.model.ProfileId;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("The wire format")
class WireWriterTest {

    private static final int VARINT = 1 << 3 | WireType.VARINT;
    private static final int FIXED64 = 1 << 3 | WireType.FIXED64;
    private static final int FIXED32 = 1 << 3 | WireType.FIXED32;
    private static final int BYTES = 1 << 3 | WireType.LENGTH_DELIMITED;

    @FunctionalInterface
    private interface Reference {
        void write(CodedOutputStream out) throws IOException;
    }

    /// Writes the same here and with protobuf, and returns a reader behind the first tag.
    private static WireReader written(Consumer<WireWriter> fields, Reference reference) throws IOException {
        var out = new WireWriter(0);
        fields.accept(out);
        var expected = new ByteArrayOutputStream();
        var coded = CodedOutputStream.newInstance(expected);
        reference.write(coded);
        coded.flush();
        assertThat(out.size()).isEqualTo(expected.size());
        var written = out.toWireBytes();
        assertThat(written.toByteArray()).isEqualTo(expected.toByteArray());
        var in = new WireReader(written);
        in.tag();
        return in;
    }

    static LongStream numbers() {
        return LongStream.concat(
                LongStream.of(0, -1, Long.MAX_VALUE, Long.MIN_VALUE),
                IntStream.range(0, 63).mapToLong(shift -> 1L << shift).flatMap(n ->
                        LongStream.of(n - 1, n, n + 1, -n)));
    }

    @DisplayName("has numbers of every size")
    @Test
    void variableNumbers() throws IOException {
        for (var number : numbers().toArray()) {
            assertThat(written(out -> out.putVarint(VARINT, number), out -> out.writeInt64(1, number)).varint())
                    .isEqualTo(number);
            assertThat(written(out -> out.putFixed64(FIXED64, number), out -> out.writeFixed64(1, number)).fixed64())
                    .isEqualTo(number);
            var small = (int) number;
            if (small != 0) {
                assertThat(written(out -> out.uint32(VARINT, small), out -> out.writeUInt32(1, small)).varint32())
                        .isEqualTo(small);
                assertThat(written(out -> out.zigZag32(VARINT, small), out -> out.writeSInt32(1, small)).zigZag32())
                        .isEqualTo(small);
                assertThat(written(out -> out.fixed32(FIXED32, small), out -> out.writeFixed32(1, small)).fixed32())
                        .isEqualTo(small);
            }
        }
    }

    @DisplayName("leaves out what is zero or empty, unless it has to be there")
    @Test
    void defaults() throws IOException {
        written(out -> {
            out.varint(VARINT, 0);
            out.uint32(VARINT, 0);
            out.zigZag32(VARINT, 0);
            out.bool(VARINT, false);
            out.fixed32(FIXED32, 0);
            out.fixed64(FIXED64, 0);
            out.float64(FIXED64, 0.0);
            out.string(BYTES, "");
            out.key(BYTES, "");
            out.bytes(BYTES, new byte[0]);
            out.traceId(BYTES, TraceId.NONE);
            out.spanId(BYTES, SpanId.NONE);
            out.profileId(BYTES, ProfileId.NONE);
            out.fixed64s(BYTES, LongValues.of());
            out.float64s(BYTES, DoubleValues.of());
            out.varints(BYTES, LongValues.of());
        }, _ -> {});
        written(out -> out.float64(FIXED64, -0.0), out -> out.writeDouble(1, -0.0));
        written(out -> out.putFloat64(FIXED64, 0.0), out -> out.writeDouble(1, 0.0));
        written(out -> out.putString(BYTES, ""), out -> out.writeString(1, ""));
        written(out -> out.putBytes(BYTES, new byte[0]), out -> out.writeByteArray(1, new byte[0]));
    }

    static Stream<String> texts() {
        var characters = List.of(
                "a", "\u007f", "\u0080", "\u00e9", "\u0141", "\u20ac", "\ud83d\ude00", "\ud83d", "\ude00");
        return Stream.of(1, 7, 8, 63, 64, 65, 127, 128, 300, 20_000).flatMap(length -> characters.stream()
                .flatMap(c -> Stream.of("x".repeat(length - 1) + c, c + "x".repeat(length - 1), c.repeat(length))));
    }

    @DisplayName("has text in UTF-8, with a question mark for half a surrogate pair")
    @ParameterizedTest
    @MethodSource("texts")
    void text(String text) throws IOException {
        var readable = new String(text.getBytes("UTF-8"), "UTF-8");
        assertThat(written(out -> out.string(BYTES, text), out -> out.writeString(1, text)).string())
                .isEqualTo(readable);
        assertThat(written(out -> out.key(BYTES, text), out -> out.writeString(1, text)).key()).isEqualTo(readable);
    }

    @DisplayName("has the same keys again wherever the first ones went")
    @Test
    void keys() throws IOException {
        var keys = IntStream.range(0, 1_000).mapToObj(i -> (i % 7 == 0 ? "\u00fcber." : "key.") + i % 300).toList();
        var in = written(
                out -> keys.reversed().forEach(key -> out.key(BYTES, key)),
                out -> {
                    for (var key : keys) {
                        out.writeString(1, key);
                    }
                });
        for (var key : keys) {
            assertThat(in.key()).isEqualTo(key);
            in.tag();
        }

        // What is taken away is not there to be copied.
        written(out -> {
            out.key(BYTES, "first");
            var before = out.size();
            out.key(BYTES, "second");
            assertThat(out.take(before)).asHexString().isEqualToIgnoringCase("0a067365636f6e64");
            out.key(BYTES, "a third one");
            out.key(BYTES, "second");
            out.key(BYTES, "first");
        }, out -> {
            out.writeString(1, "first");
            out.writeString(1, "second");
            out.writeString(1, "a third one");
            out.writeString(1, "first");
        });
    }

    @DisplayName("has ids from the first digit to the last")
    @Test
    void ids() throws IOException {
        var hex = "f102030405060708090a0b0c0d0e0f10";
        var bytes = HexFormat.of().parseHex(hex);
        assertThat(written(out -> out.traceId(BYTES, TraceId.of(hex)), out -> out.writeByteArray(1, bytes)).traceId())
                .isEqualTo(TraceId.of(hex));
        assertThat(written(out -> out.profileId(BYTES, ProfileId.of(hex)), out -> out.writeByteArray(1, bytes))
                .profileId()).isEqualTo(ProfileId.of(hex));
        assertThat(written(out -> out.spanId(BYTES, SpanId.of(hex.substring(0, 16))),
                out -> out.writeByteArray(1, bytes, 0, 8)).spanId()).isEqualTo(SpanId.of(hex.substring(0, 16)));
    }

    @DisplayName("has the numbers of a repeated field together")
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 15, 16, 17, 5_000})
    void repeatedNumbers(int count) throws IOException {
        var numbers = LongValues.of(numbers().limit(count).toArray());
        written(out -> out.fixed64s(BYTES, numbers), out -> {
            out.writeUInt32NoTag(BYTES);
            out.writeUInt32NoTag(numbers.size() * Long.BYTES);
            for (var number : numbers) {
                out.writeFixed64NoTag(number);
            }
        });
        var in = written(out -> out.varints(BYTES, numbers), out -> {
            out.writeUInt32NoTag(BYTES);
            out.writeUInt32NoTag(numbers.streamLongs().mapToInt(CodedOutputStream::computeInt64SizeNoTag).sum());
            for (var number : numbers) {
                out.writeInt64NoTag(number);
            }
        });
        assertThat(in.varints(BYTES, null).build()).isEqualTo(numbers);

        var fractions = DoubleValues.of(IntStream.range(0, count).mapToDouble(i -> i / 3.0).toArray());
        in = written(out -> out.float64s(BYTES, fractions), out -> {
            out.writeUInt32NoTag(BYTES);
            out.writeUInt32NoTag(fractions.size() * Double.BYTES);
            for (var fraction : fractions) {
                out.writeDoubleNoTag(fraction);
            }
        });
        assertThat(in.float64s(BYTES, null).build()).isEqualTo(fractions);
    }

    @DisplayName("can have the last part behind the rest")
    @Test
    void lastPartBehind() {
        var out = new WireWriter(0);
        out.string(BYTES, "written first");
        var before = out.size();
        out.string(BYTES, "second");
        assertThat(new String(out.toWireBytesWithLastPartBehind(before).toByteArray()))
                .isEqualTo("\n\rwritten first\n\u0006second");
    }

    @DisplayName("does not keep an array with much to spare")
    @Test
    void trimmed() {
        for (var expected : List.of(0, 1_000, 1_100, 5_000)) {
            var out = new WireWriter(expected);
            out.putBytes(BYTES, new byte[997]);
            var bytes = out.toWireBytes();
            assertThat(bytes.size()).isEqualTo(1_000);
            assertThat(bytes.array().length).isLessThanOrEqualTo(1_125);
        }
    }
}
