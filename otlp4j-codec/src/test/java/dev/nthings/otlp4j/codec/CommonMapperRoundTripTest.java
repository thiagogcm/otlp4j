package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.ProfileId;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import io.opentelemetry.proto.common.v1.AnyValue;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

@DisplayName("CommonMapper round-trips")
class CommonMapperRoundTripTest {

    static Stream<AttributeValue> everyAttributeValueVariant() {
        return Stream.of(
                AttributeValue.of("a string"),
                AttributeValue.of(""),
                AttributeValue.of(true),
                AttributeValue.of(false),
                AttributeValue.of(42L),
                AttributeValue.of(-7L),
                AttributeValue.of(3.14),
                AttributeValue.of(new byte[] {1, 2, 3, 4}),
                AttributeValue.of(new byte[0]),
                AttributeValue.of(List.of(
                        AttributeValue.of("nested"),
                        AttributeValue.of(1L),
                        AttributeValue.of(true))),
                AttributeValue.of(Map.of("k1", AttributeValue.of("v1"), "k2", AttributeValue.of(2L))),
                AttributeValue.empty(),
                // two levels deep: ArrayValue of KeyValueListValue of BytesValue
                AttributeValue.of(List.of(AttributeValue.of(
                        Map.of("bytes", AttributeValue.of(new byte[] {9, 8, 7}))))));
    }

    @DisplayName("Every AttributeValue variant round-trips through CommonMapper")
    @ParameterizedTest
    @MethodSource("everyAttributeValueVariant")
    void roundTripsEveryAttributeValueVariant(AttributeValue value) {
        assertThat(CommonMapper.attributeValue(CommonMapper.toAnyValue(value)))
                .as("attributeValue(toAnyValue(x)) must equal x for every variant")
                .isEqualTo(value);
    }

    @DisplayName("Empty AttributeValue maps to the default AnyValue instance")
    @Test
    void toAnyValueOfEmptyMapsToTheDefaultAnyValueInstance() {
        assertThat(CommonMapper.toAnyValue(AttributeValue.empty()))
                .isEqualTo(AnyValue.getDefaultInstance());
    }

    @DisplayName("VALUE_NOT_SET AnyValue decodes to AttributeValue.empty")
    @Test
    void valueNotSetAnyValueDecodesToEmpty() {
        // An AnyValue with no oneof case set is VALUE_NOT_SET.
        assertThat(CommonMapper.attributeValue(AnyValue.getDefaultInstance()))
                .as("VALUE_NOT_SET must surface as AttributeValue.empty()")
                .isEqualTo(AttributeValue.empty());
    }

    @DisplayName("Populated Attributes round-trip through CommonMapper")
    @Test
    void populatedAttributesRoundTrip() {
        var attributes = Attributes.builder()
                .put("str", "s")
                .put("long", 5L)
                .put("bool", true)
                .put("double", 1.5)
                .build();
        assertThat(CommonMapper.attributes(CommonMapper.toKeyValues(attributes)))
                .isEqualTo(attributes);
    }

    @DisplayName("Ids have the bytes that their digits show, and none when they are missing")
    @Test
    void ids() {
        var trace = TraceId.of("0102030405060708090a0b0c0d0e0f10");
        var span = SpanId.of("f102030405060708");
        var profile = ProfileId.of("f102030405060708090a0b0c0d0e0f10");

        assertThat(CommonMapper.bytes(trace)).isEqualTo(ByteString.fromHex("0102030405060708090a0b0c0d0e0f10"));
        assertThat(CommonMapper.bytes(span)).isEqualTo(ByteString.fromHex("f102030405060708"));
        assertThat(CommonMapper.traceId(CommonMapper.bytes(trace))).isEqualTo(trace);
        assertThat(CommonMapper.spanId(CommonMapper.bytes(span))).isEqualTo(span);
        assertThat(CommonMapper.profileId(CommonMapper.bytes(profile))).isEqualTo(profile);

        assertThat(CommonMapper.bytes(TraceId.NONE)).isEmpty();
        assertThat(CommonMapper.bytes(SpanId.NONE)).isEmpty();
        assertThat(CommonMapper.bytes(ProfileId.NONE)).isEmpty();
        assertThat(CommonMapper.traceId(ByteString.EMPTY)).isEqualTo(TraceId.NONE);
        assertThat(CommonMapper.spanId(ByteString.EMPTY)).isEqualTo(SpanId.NONE);
        assertThat(CommonMapper.profileId(ByteString.EMPTY)).isEqualTo(ProfileId.NONE);
    }

    @DisplayName("Populated Resource round-trips through CommonMapper")
    @Test
    void resourceRoundTrips() {
        var resource = new Resource(
                Attributes.builder().put("service.name", "checkout").put("k", 1L).build(), 9);
        assertThat(CommonMapper.resource(CommonMapper.toProtoResource(resource)))
                .isEqualTo(resource);
    }

    @DisplayName("Resource.EMPTY round-trips through CommonMapper")
    @Test
    void emptyResourceRoundTrips() {
        assertThat(CommonMapper.resource(CommonMapper.toProtoResource(Resource.EMPTY)))
                .isEqualTo(Resource.EMPTY);
    }

    @DisplayName("Populated InstrumentationScope round-trips through CommonMapper")
    @Test
    void scopeRoundTrips() {
        var scope = new InstrumentationScope(
                "otlp4j-test", "1.2.3", Attributes.builder().put("a", true).build(), 4);
        assertThat(CommonMapper.scope(CommonMapper.toProtoScope(scope))).isEqualTo(scope);
    }

    @DisplayName("InstrumentationScope.EMPTY round-trips through CommonMapper")
    @Test
    void emptyScopeRoundTrips() {
        assertThat(CommonMapper.scope(CommonMapper.toProtoScope(InstrumentationScope.EMPTY)))
                .isEqualTo(InstrumentationScope.EMPTY);
    }
}
