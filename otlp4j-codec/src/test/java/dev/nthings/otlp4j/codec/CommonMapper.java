package dev.nthings.otlp4j.codec;

import com.google.protobuf.ByteString;
import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.ProfileId;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import io.opentelemetry.proto.common.v1.AnyValue;
import io.opentelemetry.proto.common.v1.ArrayValue;
import io.opentelemetry.proto.common.v1.KeyValue;
import io.opentelemetry.proto.common.v1.KeyValueList;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.IntFunction;
import org.jspecify.annotations.Nullable;

/// Maps what all signals share: ids, attributes, resources and scopes.
final class CommonMapper {

    /// Looks strings up for the signals that have no `ProfilesDictionary`. OTLP has them read a reference to one
    /// as absent.
    private static final IntFunction<@Nullable String> NO_STRINGS = index -> null;

    private CommonMapper() {}

    static TraceId traceId(ByteString bytes) {
        return isId("traceId", bytes, 16) ? new TraceId(bits(bytes, 0), bits(bytes, 8)) : TraceId.NONE;
    }

    static SpanId spanId(ByteString bytes) {
        return isId("spanId", bytes, 8) ? new SpanId(bits(bytes, 0)) : SpanId.NONE;
    }

    static ProfileId profileId(ByteString bytes) {
        return isId("profileId", bytes, 16) ? new ProfileId(bits(bytes, 0), bits(bytes, 8)) : ProfileId.NONE;
    }

    private static boolean isId(String name, ByteString bytes, int length) {
        if (!bytes.isEmpty() && bytes.size() != length) {
            throw new IllegalArgumentException(
                    name + " must be " + length + " bytes (or empty), got " + bytes.size());
        }
        return !bytes.isEmpty();
    }

    private static long bits(ByteString bytes, int offset) {
        return bytes.asReadOnlyByteBuffer().getLong(offset);
    }

    static Attributes attributes(List<KeyValue> keyValues) {
        return attributes(keyValues, NO_STRINGS);
    }

    /// @param strings resolves a reference to a string table, to null when it cannot
    static Attributes attributes(List<KeyValue> keyValues, IntFunction<@Nullable String> strings) {
        if (keyValues.isEmpty()) {
            return Attributes.empty();
        }
        var map = new LinkedHashMap<String, AttributeValue>(keyValues.size());
        for (var kv : keyValues) {
            map.put(key(kv, strings), attributeValue(kv.getValue(), strings));
        }
        return Attributes.of(map);
    }

    private static String key(KeyValue kv, IntFunction<@Nullable String> strings) {
        if (kv.getKeyStrindex() == 0) {
            return kv.getKey();
        }
        var key = strings.apply(kv.getKeyStrindex());
        return key == null ? kv.getKey() : key;
    }

    static AttributeValue attributeValue(AnyValue value) {
        return attributeValue(value, NO_STRINGS);
    }

    static AttributeValue attributeValue(AnyValue value, IntFunction<@Nullable String> strings) {
        return switch (value.getValueCase()) {
            case STRING_VALUE -> AttributeValue.of(value.getStringValue());
            case BOOL_VALUE -> AttributeValue.of(value.getBoolValue());
            case INT_VALUE -> AttributeValue.of(value.getIntValue());
            case DOUBLE_VALUE -> AttributeValue.of(value.getDoubleValue());
            case BYTES_VALUE -> AttributeValue.of(value.getBytesValue().toByteArray());
            case ARRAY_VALUE -> {
                var values = new ArrayList<AttributeValue>(value.getArrayValue().getValuesCount());
                for (var element : value.getArrayValue().getValuesList()) {
                    values.add(attributeValue(element, strings));
                }
                yield AttributeValue.of(values);
            }
            case KVLIST_VALUE -> {
                var list = value.getKvlistValue();
                var map = new LinkedHashMap<String, AttributeValue>(list.getValuesCount());
                for (var kv : list.getValuesList()) {
                    map.put(key(kv, strings), attributeValue(kv.getValue(), strings));
                }
                yield AttributeValue.of(map);
            }
            case STRING_VALUE_STRINDEX -> {
                var string = strings.apply(value.getStringValueStrindex());
                yield string == null ? AttributeValue.empty() : AttributeValue.of(string);
            }
            case VALUE_NOT_SET -> AttributeValue.empty();
        };
    }

    static Resource resource(io.opentelemetry.proto.resource.v1.Resource resource) {
        return resource(resource, NO_STRINGS);
    }

    static Resource resource(
            io.opentelemetry.proto.resource.v1.Resource resource, IntFunction<@Nullable String> strings) {
        return new Resource(
                attributes(resource.getAttributesList(), strings), resource.getDroppedAttributesCount());
    }

    static InstrumentationScope scope(io.opentelemetry.proto.common.v1.InstrumentationScope scope) {
        return scope(scope, NO_STRINGS);
    }

    static InstrumentationScope scope(
            io.opentelemetry.proto.common.v1.InstrumentationScope scope, IntFunction<@Nullable String> strings) {
        return new InstrumentationScope(
                scope.getName(),
                scope.getVersion(),
                attributes(scope.getAttributesList(), strings),
                scope.getDroppedAttributesCount());
    }

    static ByteString bytes(TraceId id) {
        return id.isEmpty() ? ByteString.EMPTY : bytes(id.high(), id.low());
    }

    static ByteString bytes(SpanId id) {
        return id.isEmpty() ? ByteString.EMPTY : bytes(id.value());
    }

    static ByteString bytes(ProfileId id) {
        return id.isEmpty() ? ByteString.EMPTY : bytes(id.high(), id.low());
    }

    private static ByteString bytes(long... bits) {
        var buffer = ByteBuffer.allocate(Long.BYTES * bits.length);
        for (var each : bits) {
            buffer.putLong(each);
        }
        return ByteString.copyFrom(buffer.flip());
    }

    static List<KeyValue> toKeyValues(Attributes attributes) {
        var result = new ArrayList<KeyValue>(attributes.size());
        attributes.forEach((key, value) ->
                result.add(KeyValue.newBuilder().setKey(key).setValue(toAnyValue(value)).build()));
        return result;
    }

    static AnyValue toAnyValue(AttributeValue value) {
        return switch (value) {
            case AttributeValue.StringValue(var s) -> AnyValue.newBuilder().setStringValue(s).build();
            case AttributeValue.BoolValue(var b) -> AnyValue.newBuilder().setBoolValue(b).build();
            case AttributeValue.LongValue(var l) -> AnyValue.newBuilder().setIntValue(l).build();
            case AttributeValue.DoubleValue(var d) -> AnyValue.newBuilder().setDoubleValue(d).build();
            case AttributeValue.BytesValue(var bytes) ->
                AnyValue.newBuilder().setBytesValue(ByteString.copyFrom(bytes)).build();
            case AttributeValue.ArrayValue(var values) -> {
                var array = ArrayValue.newBuilder();
                for (var element : values) {
                    array.addValues(toAnyValue(element));
                }
                yield AnyValue.newBuilder().setArrayValue(array).build();
            }
            case AttributeValue.KeyValueListValue(var values) -> {
                var list = KeyValueList.newBuilder();
                values.forEach((key, element) -> list.addValues(KeyValue.newBuilder()
                        .setKey(key)
                        .setValue(toAnyValue(element))));
                yield AnyValue.newBuilder().setKvlistValue(list).build();
            }
            case AttributeValue.Empty() -> AnyValue.getDefaultInstance();
        };
    }

    static io.opentelemetry.proto.resource.v1.Resource toProtoResource(Resource resource) {
        return toProtoResource(resource, toKeyValues(resource.attributes()));
    }

    static io.opentelemetry.proto.resource.v1.Resource toProtoResource(Resource resource, List<KeyValue> attributes) {
        return io.opentelemetry.proto.resource.v1.Resource.newBuilder()
                .addAllAttributes(attributes)
                .setDroppedAttributesCount(resource.droppedAttributesCount())
                .build();
    }

    static io.opentelemetry.proto.common.v1.InstrumentationScope toProtoScope(InstrumentationScope scope) {
        return toProtoScope(scope, toKeyValues(scope.attributes()));
    }

    static io.opentelemetry.proto.common.v1.InstrumentationScope toProtoScope(
            InstrumentationScope scope, List<KeyValue> attributes) {
        return io.opentelemetry.proto.common.v1.InstrumentationScope.newBuilder()
                .setName(scope.name())
                .setVersion(scope.version())
                .addAllAttributes(attributes)
                .setDroppedAttributesCount(scope.droppedAttributesCount())
                .build();
    }
}
