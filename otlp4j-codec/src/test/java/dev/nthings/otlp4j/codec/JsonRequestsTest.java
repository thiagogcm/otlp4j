package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.common.v1.AnyValue;
import io.opentelemetry.proto.logs.v1.LogRecord;
import io.opentelemetry.proto.metrics.v1.ExponentialHistogramDataPoint;
import io.opentelemetry.proto.metrics.v1.NumberDataPoint;
import io.opentelemetry.proto.trace.v1.Span;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Function;
import java.util.random.RandomGenerator;
import java.util.regex.Pattern;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("OTLP/JSON requests")
class JsonRequestsTest {

    private static final long BASE_SEED = 900_000L;
    private static final int CASE_COUNT = 100;
    private static final Pattern IDS = Pattern.compile("(?<=\"(traceId|spanId|parentSpanId|profileId)\": \")[^\"]*");

    static Stream<ModelGen.Case<Message>> requests() {
        return Stream.<Function<RandomGenerator, Message>>of(
                        ModelGen::protoTraceRequest, ModelGen::protoMetricsRequest,
                        ModelGen::protoLogsRequest, ModelGen::protoProfilesRequestRich)
                .flatMap(generator -> LongStream.range(BASE_SEED, BASE_SEED + CASE_COUNT)
                        .mapToObj(seed -> new ModelGen.Case<>(seed, generator.apply(ModelGen.seeded(seed)))));
    }

    @DisplayName("a request of any signal becomes the very bytes that protobuf writes for it")
    @ParameterizedTest
    @MethodSource("requests")
    void everyField(ModelGen.Case<Message> testCase) throws Exception {
        var request = testCase.value();

        assertThat(protobuf(json(request), request.getDescriptorForType()))
                .as("seed=%d", testCase.seed())
                .isEqualTo(request.toByteArray());
    }

    @DisplayName("the length in front of a message takes no more bytes than it needs")
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 119, 120, 121, 127, 128, 16_000, 16_384, 2_097_152})
    void lengths(int size) throws Exception {
        var text = "x".repeat(size);
        // The second one follows a longer one, and the last one a shorter one.
        var request = ExportLogsServiceRequest.newBuilder();
        for (var body : List.of(text + text, text, "", text)) {
            request.addResourceLogsBuilder().addScopeLogsBuilder().addLogRecordsBuilder()
                    .setBody(AnyValue.newBuilder().setStringValue(body));
        }

        assertThat(protobuf(json(request.build()), ExportLogsServiceRequest.getDescriptor()))
                .isEqualTo(request.build().toByteArray());
    }

    @DisplayName("an integer is read from a string, a number, an exponent, or a zero fraction")
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "1700000000000000001     | 1700000000000000001",
            "\"1700000000000000001\" | 1700000000000000001",
            "1.7e+18                 | 1700000000000000000",
            "1700000000000000000.0   | 1700000000000000000",
            "\"18446744073709551615\"| -1",
            "18446744073709551615    | -1",
    })
    void integers(String written, long expected) throws Exception {
        assertThat(Span.parseFrom(protobuf("{\"startTimeUnixNano\": " + written + "}", Span.getDescriptor()))
                .getStartTimeUnixNano()).isEqualTo(expected);
    }

    @DisplayName("a double can be written as a string, which is the only way to write the ones JSON lacks")
    @ParameterizedTest
    @CsvSource({"1.5, 1.5", "7, 7", "-0, -0.0", "'\"1.5\"', 1.5", "'\"NaN\"', NaN", "'\"-Infinity\"', -Infinity"})
    void doubles(String written, Double expected) throws Exception {
        assertThat(NumberDataPoint.parseFrom(protobuf("{\"asDouble\": " + written + "}", NumberDataPoint.getDescriptor()))
                .getAsDouble()).isEqualTo(expected);
    }

    @DisplayName("ids are hexadecimal in either case")
    @Test
    void ids() throws Exception {
        var span = Span.parseFrom(protobuf("""
                {"traceId": "5B8EFFF798038103D269B633813FC60C", "spanId": "eee19b7ec3c1b174", "parentSpanId": ""}
                """, Span.getDescriptor()));

        assertThat(span.getTraceId()).isEqualTo(ByteString.fromHex("5b8efff798038103d269b633813fc60c"));
        assertThat(span.getSpanId()).isEqualTo(ByteString.fromHex("eee19b7ec3c1b174"));
        assertThat(span.getParentSpanId()).isEmpty();
    }

    @DisplayName("bytes are base64 in the standard or the URL-safe alphabet, padded or not")
    @ParameterizedTest
    @ValueSource(strings = {"+/+/+w==", "-_-_-w"})
    void bytes(String written) throws Exception {
        assertThat(AnyValue.parseFrom(protobuf("{\"bytesValue\": \"" + written + "\"}", AnyValue.getDescriptor()))
                .getBytesValue()).isEqualTo(ByteString.fromHex("fbffbffb"));
    }

    @DisplayName("an unknown field, a field under its protobuf name, and a null are as good as absent")
    @Test
    void ignoredFields() throws Exception {
        var record = LogRecord.parseFrom(protobuf("""
                {
                  "eventName": "kept",
                  "fromTheFuture": {"nested": [1, {"a": null}, "x"]},
                  "severity_text": "ignored",
                  "body": null,
                  "attributes": null
                }
                """, LogRecord.getDescriptor()));

        assertThat(record.toByteArray())
                .isEqualTo(LogRecord.newBuilder().setEventName("kept").build().toByteArray());
    }

    @DisplayName("a value that equals the default is still a value where protobuf tells them apart")
    @Test
    void presence() throws Exception {
        assertThat(NumberDataPoint.parseFrom(protobuf("{\"asInt\": \"0\"}", NumberDataPoint.getDescriptor())).hasAsInt())
                .isTrue();
        assertThat(ExponentialHistogramDataPoint.parseFrom(
                protobuf("{\"positive\": {}, \"min\": 0}", ExponentialHistogramDataPoint.getDescriptor())))
                .matches(ExponentialHistogramDataPoint::hasPositive)
                .matches(ExponentialHistogramDataPoint::hasMin)
                .matches(point -> !point.hasMax());
    }

    @DisplayName("a string cut in the middle of an emoji costs that character, not the request")
    @Test
    void unpairedSurrogate() throws Exception {
        assertThat(AnyValue.parseFrom(protobuf("{\"stringValue\": \"ok \\ud83d\"}", AnyValue.getDescriptor()))
                .getStringValue()).isEqualTo("ok ?");
    }

    @DisplayName("a body that is not the message is refused, saying why and where")
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "``                                                             | expected an object",
            "[]                                                             | expected an object",
            "{} {}                                                          | expected the end of the document",
            "{\"spans\": [{\"name\": \"a\"}                                 | invalid JSON at line 1, column 25",
            "{\"spans\": {}}                                                | expected an array at /spans",
            "{\"spans\": [{\"name\": 1}]}                                   | expected a string at /spans/0/name",
            "{\"spans\": [{\"traceId\": \"xyz\"}]}                          | expected a hexadecimal string at /spans/0/traceId",
            "{\"spans\": [{\"kind\": \"SPAN_KIND_SERVER\"}]}                | expected a signed 32-bit integer at /spans/0/kind",
            "{\"spans\": [{\"kind\": 2147483648}]}                          | expected a signed 32-bit integer at /spans/0/kind",
            "{\"spans\": [{\"flags\": -1}]}                                 | expected an unsigned 32-bit integer at /spans/0/flags",
            "{\"spans\": [{\"flags\": 4294967296}]}                         | expected an unsigned 32-bit integer at /spans/0/flags",
            "{\"spans\": [{\"endTimeUnixNano\": 1.5}]}                      | expected an unsigned 64-bit integer at /spans/0/endTimeUnixNano",
            "{\"spans\": [{\"endTimeUnixNano\": 1e999999999}]}              | expected an unsigned 64-bit integer at /spans/0/endTimeUnixNano",
            "{\"spans\": [{\"endTimeUnixNano\": 1e-999999999}]}             | expected an unsigned 64-bit integer at /spans/0/endTimeUnixNano",
            "{\"spans\": [{\"endTimeUnixNano\": 100e2147483647}]}           | expected an unsigned 64-bit integer at /spans/0/endTimeUnixNano",
            "{\"spans\": [{\"endTimeUnixNano\": \"18446744073709551616\"}]} | expected an unsigned 64-bit integer at /spans/0/endTimeUnixNano",
    })
    void refused(String json, String problem) {
        assertThatThrownBy(() -> protobuf(json, io.opentelemetry.proto.trace.v1.ScopeSpans.getDescriptor()))
                .isInstanceOf(InvalidProtocolBufferException.class)
                .hasMessage(problem);
    }

    @DisplayName("nesting without end is refused, in a known field and in an unknown one")
    @ParameterizedTest
    @ValueSource(strings = {"{\"arrayValue\":{\"values\":[", "{\"unknown\":["})
    void endlessNesting(String level) {
        assertThatThrownBy(() -> protobuf(level.repeat(100_000), AnyValue.getDescriptor()))
                .isInstanceOf(InvalidProtocolBufferException.class);
    }

    private static byte[] protobuf(String json, Descriptor type) throws InvalidProtocolBufferException {
        return JsonRequests.toProtobuf(json.getBytes(StandardCharsets.UTF_8), type).toByteArray();
    }

    private static DynamicMessage translate(String json, Descriptor type) throws InvalidProtocolBufferException {
        return DynamicMessage.parseFrom(type, protobuf(json, type));
    }

    /// Writes a message as OTLP/JSON: with protobuf's own printer, then with the ids in hexadecimal. The
    /// printer reads a generated message by reflection, which JPMS denies it, and a dynamic one without.
    private static String json(Message message) throws InvalidProtocolBufferException {
        var printed = JsonFormat.printer().printingEnumsAsInts()
                .print(DynamicMessage.parseFrom(message.getDescriptorForType(), message.toByteString()));
        return IDS.matcher(printed)
                .replaceAll(id -> HexFormat.of().formatHex(Base64.getDecoder().decode(id.group())));
    }
}
