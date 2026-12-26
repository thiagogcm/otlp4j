package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Function;
import java.util.random.RandomGenerator;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/// Protobuf's own parser is the reference for which requests are valid and what is in them.
@DisplayName("A received request")
class ReceivedRequestsTest {

    private static final long BASE_SEED = 300_000L;
    private static final int CASE_COUNT = 100;
    private static final int MUTATIONS = 40;

    private record Generator(Signal<?> signal, Function<RandomGenerator, Message> request) {}

    static Stream<Arguments> requests() {
        return Stream.of(
                        new Generator(Signal.TRACES, ModelGen::protoTraceRequest),
                        new Generator(Signal.METRICS, ModelGen::protoMetricsRequest),
                        new Generator(Signal.LOGS, ModelGen::protoLogsRequest),
                        new Generator(Signal.PROFILES, ModelGen::protoProfilesRequestRich))
                .flatMap(generator -> LongStream.range(BASE_SEED, BASE_SEED + CASE_COUNT).mapToObj(seed -> {
                    var rng = ModelGen.seeded(seed);
                    return Arguments.of(generator.signal(),
                            Named.of("seed=" + seed, generator.request().apply(rng)), rng);
                }));
    }

    @DisplayName("is passed on as it is, and tells what is in it")
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("requests")
    void valid(Signal<?> signal, Message request) throws Exception {
        var bytes = request.toByteArray();

        var payload = ExportRequests.decode(signal, bytes, WireEncoding.PROTOBUF);

        assertThat(ExportRequests.bytes(payload).array()).isSameAs(bytes);
        assertHolds(payload, request);
    }

    @DisplayName("is refused exactly when protobuf refuses it")
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("requests")
    void mutated(Signal<?> signal, Message request, RandomGenerator rng) throws Exception {
        var valid = request.toByteArray();
        for (var i = 0; i < MUTATIONS; i++) {
            assertSameAsProtobuf(signal, request, mutate(valid, rng));
        }
    }

    @DisplayName("in which messages come in parts is passed on with each in one piece")
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("requests")
    void inParts(Signal<?> signal, Message request, RandomGenerator rng) throws Exception {
        var whole = request.toByteArray();
        var parts = inParts(whole, request.getDescriptorForType(), rng);

        var payload = ExportRequests.decode(signal, parts, WireEncoding.PROTOBUF);

        assertThat(request.getParserForType().parseFrom(parts)).isEqualTo(request);
        assertThat(ExportRequests.bytes(payload)).isEqualTo(WireBytes.of(whole));
        assertHolds(payload, request);
    }

    @DisplayName("is judged by the rules of the wire format")
    @ParameterizedTest(name = "{0}")
    @CsvSource(nullValues = "-", value = {
            "nothing,                              '',                     -",
            "an empty group,                       0a00,                   -",
            "an unknown field,                     f83e2a,                 -",
            "a known field with another wire type, 082a,                   -",
            "a group,                              fb3e082afc3e,           -",
            "a group in a group,                   fb3e0b0cfc3e,           -",
            "invalid UTF-8 in an unknown field,    fa3e01ff,               -",
            "characters of every length,           0a0c1a0a61c3a9e282acf09f9880, -",
            "a tag without a value,                0a,                     a message ends in the middle of a field",
            "a value that is cut,                  0a0500,                 a message ends in the middle of a field",
            "a message that outgrows its parent,   0a020a05,               a message ends in the middle of a field",
            "a cut fixed 64-bit number,            f93e00000000,           a message ends in the middle of a field",
            "a cut fixed 32-bit number,            fd3e0000,               a message ends in the middle of a field",
            "a number of eleven bytes,             f83e8080808080808080808001, a number takes more than 10 bytes",
            "a negative length,                    0affffffff0f,           a length is negative",
            "the field number 0,                   0000,                   a field has the number 0",
            "the wire type 6,                      0e00,                   a field has the unknown wire type 6",
            "the wire type 7,                      0f00,                   a field has the unknown wire type 7",
            "the end of no group,                  0c,                     a group ends that did not start",
            "a group without an end,               fb3e082a,               a group does not end",
            "a group with the end of another,      fb3e843f,               a group ends that did not start",
            "an invalid schema URL,                0a031a01ff,             a string is not valid UTF-8",
            "an overlong character,                0a041a02c080,           a string is not valid UTF-8",
            "half a surrogate pair,                0a051a03eda080,         a string is not valid UTF-8",
            "a character above U+10FFFF,           0a061a04f4908080,       a string is not valid UTF-8",
            "a character without its end,          0a041a02e282,           a string is not valid UTF-8",
            "a character that does not go on,      0a051a03e28241,         a string is not valid UTF-8",
    })
    void wireFormat(String description, String hex, String problem) throws Exception {
        var bytes = HexFormat.of().parseHex(hex.strip());

        assertSameAsProtobuf(Signal.TRACES, ExportTraceServiceRequest.getDefaultInstance(), bytes);
        if (problem == null) {
            assertThat(ExportRequests.decode(Signal.TRACES, bytes, WireEncoding.PROTOBUF).itemCount()).isZero();
        } else {
            assertThatThrownBy(() -> ExportRequests.decode(Signal.TRACES, bytes, WireEncoding.PROTOBUF))
                    .isInstanceOf(InvalidRequestException.class)
                    .hasMessage(problem);
        }
    }

    @DisplayName("may nest messages as deep as protobuf lets them be")
    @Test
    void nesting() throws Exception {
        for (var levels = 40; levels < 60; levels++) {
            // Each array takes two levels, below the seven of the request, its groups, the record and its body.
            var body = new byte[0];
            for (var i = 0; i < levels; i++) {
                body = field(5, field(1, body));
            }
            var request = field(1, field(2, field(2, field(5, body))));
            assertSameAsProtobuf(Signal.LOGS, ExportLogsServiceRequest.getDefaultInstance(), request);
        }
        var groups = new byte[400];
        Arrays.fill(groups, 0, 200, (byte) 0x3b);
        Arrays.fill(groups, 200, 400, (byte) 0x3c);
        assertThatThrownBy(() -> ExportRequests.decode(Signal.LOGS, groups, WireEncoding.PROTOBUF))
                .hasMessage("messages are nested more than 100 deep");
    }

    @DisplayName("has the last kind of data and the last kind of value of those it chooses between")
    @Test
    void lastChoiceWins() throws Exception {
        var point = field(1, new byte[0]);
        var gauge = field(5, join(point, point, point));
        var sum = field(7, point);
        assertThat(itemsOfMetric(join(gauge, sum))).isEqualTo(1);
        assertThat(itemsOfMetric(join(sum, gauge))).isEqualTo(3);
        assertThat(itemsOfMetric(join(gauge, gauge))).isEqualTo(6);
        // Not so with protobuf for Java, which finds six points because it forgets that the sum came in between.
        assertThat(itemsOfMetric(join(gauge, sum, gauge))).isEqualTo(3);

        var text = field(1, "text".getBytes());
        var array = field(5, field(1, field(1, "element".getBytes())));
        assertThat(resourceValue(join(array, text))).isEqualTo("StringValue[value=text]");
        assertThat(resourceValue(join(text, array)))
                .isEqualTo("ArrayValue[values=[StringValue[value=element]]]");
        assertThat(resourceValue(join(array, array)))
                .isEqualTo("ArrayValue[values=[StringValue[value=element], StringValue[value=element]]]");
        assertThat(resourceValue(join(array, text, array)))
                .isEqualTo("ArrayValue[values=[StringValue[value=element]]]");
        assertThat(resourceValue(join(array, array, text))).isEqualTo("StringValue[value=text]");
    }

    private static long itemsOfMetric(byte[] metric) throws Exception {
        var request = field(1, field(2, field(2, metric)));
        return ExportRequests.decode(Signal.METRICS, request, WireEncoding.PROTOBUF).itemCount();
    }

    private static String resourceValue(byte[] value) throws Exception {
        var attribute = join(field(1, "key".getBytes()), field(2, value));
        var request = field(1, field(1, field(1, attribute)));
        var payload = ExportRequests.decode(Signal.TRACES, request, WireEncoding.PROTOBUF);
        var expected = payload.data().resourceSpans().getFirst().resource().attributes();
        assertThat(payload.resourceAttributes()).containsExactly(expected);
        return String.valueOf(expected.get("key"));
    }

    private static <T extends SignalData> void assertSameAsProtobuf(Signal<T> signal, Message type, byte[] bytes)
            throws Exception {
        Message expected;
        try {
            expected = type.getParserForType().parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            assertThatThrownBy(() -> ExportRequests.decode(signal, bytes, WireEncoding.PROTOBUF))
                    .as("%s, which protobuf refuses with: %s", HexFormat.of().formatHex(bytes), e.getMessage())
                    .isInstanceOf(InvalidRequestException.class);
            return;
        }
        var payload = ExportRequests.decode(signal, bytes, WireEncoding.PROTOBUF);
        assertThat(type.getParserForType().parseFrom(ExportRequests.bytes(payload).toByteArray()))
                .as(HexFormat.of().formatHex(bytes))
                .isEqualTo(expected);
        assertHolds(payload, expected);
    }

    private static void assertHolds(Payload<?> payload, Message expected) {
        assertThat(payload.itemCount()).isEqualTo(itemCount(expected));
        assertThat(payload.resourceAttributes()).isEqualTo(resourceAttributes(expected));
    }

    private static long itemCount(Message request) {
        return switch (request) {
            case ExportTraceServiceRequest traces -> traces.getResourceSpansList().stream()
                    .flatMap(group -> group.getScopeSpansList().stream())
                    .mapToLong(scope -> scope.getSpansCount()).sum();
            case ExportMetricsServiceRequest metrics -> metrics.getResourceMetricsList().stream()
                    .flatMap(group -> group.getScopeMetricsList().stream())
                    .flatMap(scope -> scope.getMetricsList().stream())
                    .mapToLong(metric -> switch (metric.getDataCase()) {
                        case GAUGE -> metric.getGauge().getDataPointsCount();
                        case SUM -> metric.getSum().getDataPointsCount();
                        case HISTOGRAM -> metric.getHistogram().getDataPointsCount();
                        case EXPONENTIAL_HISTOGRAM -> metric.getExponentialHistogram().getDataPointsCount();
                        case SUMMARY -> metric.getSummary().getDataPointsCount();
                        case DATA_NOT_SET -> 0;
                    }).sum();
            case ExportLogsServiceRequest logs -> logs.getResourceLogsList().stream()
                    .flatMap(group -> group.getScopeLogsList().stream())
                    .mapToLong(scope -> scope.getLogRecordsCount()).sum();
            case ExportProfilesServiceRequest profiles -> profiles.getResourceProfilesList().stream()
                    .flatMap(group -> group.getScopeProfilesList().stream())
                    .mapToLong(scope -> scope.getProfilesCount()).sum();
            default -> throw new IllegalArgumentException(request.getDescriptorForType().getFullName());
        };
    }

    private static List<Attributes> resourceAttributes(Message request) {
        return switch (request) {
            case ExportTraceServiceRequest traces -> traces.getResourceSpansList().stream()
                    .map(group -> CommonMapper.attributes(group.getResource().getAttributesList())).toList();
            case ExportMetricsServiceRequest metrics -> metrics.getResourceMetricsList().stream()
                    .map(group -> CommonMapper.attributes(group.getResource().getAttributesList())).toList();
            case ExportLogsServiceRequest logs -> logs.getResourceLogsList().stream()
                    .map(group -> CommonMapper.attributes(group.getResource().getAttributesList())).toList();
            case ExportProfilesServiceRequest profiles -> {
                var strings = profiles.getDictionary().getStringTableList();
                yield profiles.getResourceProfilesList().stream()
                        .map(group -> CommonMapper.attributes(group.getResource().getAttributesList(),
                                index -> index == 0 && strings.isEmpty() ? ""
                                        : index >= 0 && index < strings.size() ? strings.get(index) : null))
                        .toList();
            }
            default -> throw new IllegalArgumentException(request.getDescriptorForType().getFullName());
        };
    }

    /// Changes, removes, repeats or cuts off something.
    private static byte[] mutate(byte[] valid, RandomGenerator rng) {
        if (valid.length == 0) {
            return new byte[] {(byte) rng.nextInt()};
        }
        var from = rng.nextInt(valid.length);
        var to = Math.min(valid.length, from + 1 + rng.nextInt(12));
        var before = Arrays.copyOf(valid, from);
        var middle = Arrays.copyOfRange(valid, from, to);
        var after = Arrays.copyOfRange(valid, to, valid.length);
        return switch (rng.nextInt(5)) {
            case 0 -> before;
            case 1 -> join(before, after);
            case 2 -> join(before, middle, middle, after);
            case 3 -> {
                middle[0] ^= (byte) (1 << rng.nextInt(8));
                yield join(before, middle, after);
            }
            default -> {
                rng.nextBytes(middle);
                yield join(before, middle, after);
            }
        };
    }

    /// The same message with every message of which there is one cut into parts, at any depth.
    private static byte[] inParts(byte[] message, Descriptor type, RandomGenerator rng) throws IOException {
        var out = new ByteArrayOutputStream();
        for (var field : fields(message)) {
            var in = CodedInputStream.newInstance(field);
            var descriptor = type.findFieldByNumber(in.readTag() >>> 3);
            if (descriptor.getJavaType() != com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE) {
                out.write(field);
                continue;
            }
            var content = inParts(in.readByteArray(), descriptor.getMessageType(), rng);
            if (descriptor.isRepeated()) {
                out.write(field(descriptor.getNumber(), content));
                continue;
            }
            var part = new ByteArrayOutputStream();
            for (var inner : fields(content)) {
                if (rng.nextInt(3) == 0) {
                    out.write(field(descriptor.getNumber(), part.toByteArray()));
                    part.reset();
                }
                part.write(inner);
            }
            out.write(field(descriptor.getNumber(), part.toByteArray()));
        }
        return out.toByteArray();
    }

    /// The encoded fields of a message, each with its tag.
    private static List<byte[]> fields(byte[] message) throws IOException {
        var fields = new ArrayList<byte[]>();
        var in = CodedInputStream.newInstance(message);
        for (var from = 0; !in.isAtEnd(); from = in.getTotalBytesRead()) {
            in.skipField(in.readTag());
            fields.add(Arrays.copyOfRange(message, from, in.getTotalBytesRead()));
        }
        return fields;
    }

    private static byte[] field(int number, byte[] content) {
        var result = new byte[CodedOutputStream.computeByteArraySize(number, content)];
        try {
            CodedOutputStream.newInstance(result).writeByteArray(number, content);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
        return result;
    }

    private static byte[] join(byte[]... parts) {
        var out = new ByteArrayOutputStream();
        for (var part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }
}
