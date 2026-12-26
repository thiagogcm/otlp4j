package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import com.google.protobuf.Message;
import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.testing.TransportFixtures;
import java.util.List;
import java.util.function.Function;
import java.util.random.RandomGenerator;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/// The code that protobuf generates from the specification is the reference for how a batch is written and read.
@DisplayName("A request codec")
class RequestCodecTest {

    private static final long BASE_SEED = 900_000L;
    private static final int CASE_COUNT = 100;
    private static final int MUTATIONS = 40;

    /// What a signal is tested with.
    record Case<T extends SignalData, REQ extends Message>(
            ReferenceMapper<T, REQ> reference,
            Function<RandomGenerator, T> batch,
            Function<RandomGenerator, REQ> request) {

        RequestCodec<T> codec() {
            return RequestCodecs.of(reference.signal());
        }

        /// What a batch means, whichever dictionary it is written with.
        T read(byte[] bytes) throws Exception {
            return reference.toDomain(reference.parser().parseFrom(bytes));
        }

        @Override
        public String toString() {
            return reference.signal().toString();
        }
    }

    static Stream<Arguments> cases() {
        return Stream.of(
                        new Case<>(ReferenceMapper.TRACES, ModelGen::tracesData, ModelGen::protoTraceRequest),
                        new Case<>(ReferenceMapper.METRICS, ModelGen::metricsData, ModelGen::protoMetricsRequest),
                        new Case<>(ReferenceMapper.LOGS, ModelGen::logsData, ModelGen::protoLogsRequest),
                        new Case<>(
                                ReferenceMapper.PROFILES,
                                rng -> TransportFixtures.profiles(ModelGen.profile(rng)),
                                ModelGen::protoProfilesRequestRich))
                .flatMap(each -> LongStream.range(BASE_SEED, BASE_SEED + CASE_COUNT)
                        .mapToObj(seed -> Arguments.of(each, seed)));
    }

    @DisplayName("writes what protobuf writes")
    @ParameterizedTest(name = "{0} seed={1}")
    @MethodSource("cases")
    <T extends SignalData, REQ extends Message> void encode(Case<T, REQ> signal, long seed) throws Exception {
        var batch = signal.batch().apply(ModelGen.seeded(seed));

        var encoded = signal.codec().encode(batch);
        var bytes = encoded.toByteArray();

        assertThat(signal.read(bytes)).isEqualTo(batch);
        assertThat(signal.codec().decode(WireBytes.of(bytes))).isEqualTo(batch);
        var reference = signal.reference().toProto(batch).toByteArray();
        if (signal.codec().concatenates()) {
            assertThat(bytes).isEqualTo(reference);
        } else {
            // The entries of the dictionary are in another order, which may change how long a few references are.
            assertThat(signal.reference().parser().parseFrom(bytes).toByteArray()).isEqualTo(bytes);
            assertThat(bytes.length).isBetween(reference.length - reference.length / 50, reference.length + 50);
        }
        // What is found out without decoding the request is what the batch says.
        assertThat(signal.codec().itemCount(encoded)).isEqualTo(batch.itemCount());
        assertThat(signal.codec().resourceAttributes(encoded))
                .isEqualTo(signal.codec().signal().resourceAttributes(batch));
    }

    @DisplayName("reads what protobuf reads")
    @ParameterizedTest(name = "{0} seed={1}")
    @MethodSource("cases")
    <T extends SignalData, REQ extends Message> void decode(Case<T, REQ> signal, long seed) throws Exception {
        var rng = ModelGen.seeded(seed);
        var request = signal.request().apply(rng);
        var expected = signal.reference().toDomain(request);
        var bytes = request.toByteArray();
        var type = request.getDescriptorForType();

        assertThat(decode(signal, bytes)).isEqualTo(expected);
        assertThat(decode(signal, WireMessages.inParts(bytes, type, rng))).isEqualTo(expected);
        assertThat(decode(signal, WireMessages.numbersApart(bytes, type, rng))).isEqualTo(expected);
        if (signal.codec().concatenates()) {
            // The batch lost nothing of the request. With a dictionary the same request can be written in many ways.
            assertThat(signal.codec().encode(expected).toByteArray()).isEqualTo(bytes);
        }
    }

    @DisplayName("reads a damaged request that is still a valid one as protobuf does")
    @ParameterizedTest(name = "{0} seed={1}")
    @MethodSource("cases")
    <T extends SignalData, REQ extends Message> void mutated(Case<T, REQ> signal, long seed) throws Exception {
        var rng = ModelGen.seeded(seed);
        var valid = signal.request().apply(rng).toByteArray();
        for (var i = 0; i < MUTATIONS; i++) {
            WireBytes request;
            try {
                request = WireValidator.check(
                        WireBytes.of(WireMessages.mutate(valid, rng)), signal.codec().type());
            } catch (MalformedMessageException e) {
                continue;
            }
            T expected;
            try {
                expected = signal.read(request.toByteArray());
            } catch (IllegalArgumentException e) {
                assertThatIllegalArgumentException().isThrownBy(() -> signal.codec().decode(request));
                continue;
            }
            T decoded;
            try {
                decoded = signal.codec().decode(request);
            } catch (IllegalArgumentException e) {
                // The reference does not see an id of the wrong length when the same message has another one.
                assertThat(e).hasMessageMatching("\\w+Id must be \\d+ bytes \\(or empty\\), got \\d+");
                continue;
            }
            assertThat(decoded).isEqualTo(expected);
            // What has been read can be written, whatever it was.
            assertThat(signal.read(signal.codec().encode(expected).toByteArray())).isEqualTo(expected);
        }
    }

    private static <T extends SignalData> T decode(Case<T, ?> signal, byte[] request) {
        return signal.codec().decode(WireValidator.check(WireBytes.of(request), signal.codec().type()));
    }

    static Stream<AttributeValue> values() {
        return Stream.of(
                AttributeValue.of("a string"),
                AttributeValue.of(""),
                AttributeValue.of(true),
                AttributeValue.of(false),
                AttributeValue.of(42L),
                AttributeValue.of(0L),
                AttributeValue.of(-7L),
                AttributeValue.of(Long.MIN_VALUE),
                AttributeValue.of(3.14),
                AttributeValue.of(0.0),
                AttributeValue.of(-0.0),
                AttributeValue.of(Double.NaN),
                AttributeValue.of(new byte[] {1, 2, 3, 4}),
                AttributeValue.of(new byte[0]),
                AttributeValue.of(List.of()),
                AttributeValue.of(List.of(
                        AttributeValue.of("nested"), AttributeValue.empty(), AttributeValue.of(true))),
                AttributeValue.of(Attributes.empty()),
                AttributeValue.of(
                        Attributes.builder().put("k1", "v1").put("", 2).put("k3", AttributeValue.empty()).build()),
                AttributeValue.of(List.of(
                        AttributeValue.of(Attributes.of("k", "v")), AttributeValue.of(List.of()))),
                AttributeValue.empty());
    }

    @DisplayName("writes and reads every kind of attribute value")
    @ParameterizedTest
    @MethodSource("values")
    void attributeValues(AttributeValue value) throws Exception {
        var out = new WireWriter(0);
        AttributeWriter.value(out, AttributeReader.ELEMENTS, value);
        var field = out.toWireBytes();

        assertThat(field.toByteArray())
                .isEqualTo(WireMessages.field(1, CommonMapper.toAnyValue(value).toByteArray()));
        var in = new WireReader(field);
        assertThat(in.find(AttributeReader.ELEMENTS)).isTrue();
        assertThat(AttributeReader.value(in, StringTable.NONE)).isEqualTo(value);
        assertThat(in.hasMore()).isFalse();
    }
}
