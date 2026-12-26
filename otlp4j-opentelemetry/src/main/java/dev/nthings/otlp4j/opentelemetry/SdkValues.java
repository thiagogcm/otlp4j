package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import io.opentelemetry.api.common.KeyValue;
import io.opentelemetry.api.common.Value;
import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;

/// Maps the values that all signals of the SDK share.
final class SdkValues {

    private SdkValues() {}

    static Attributes attributesOf(io.opentelemetry.api.common.Attributes sdkAttributes) {
        if (sdkAttributes.isEmpty()) {
            return Attributes.empty();
        }
        var values = LinkedHashMap.<String, AttributeValue>newLinkedHashMap(sdkAttributes.size());
        sdkAttributes.forEach((key, value) -> values.put(key.getKey(), attributeValueOf(value)));
        return Attributes.of(values);
    }

    private static AttributeValue attributeValueOf(Object value) {
        return switch (value) {
            case Value<?> sdkValue -> valueOf(sdkValue);
            case String string -> AttributeValue.of(string);
            case Boolean bool -> AttributeValue.of(bool);
            case Long number -> AttributeValue.of(number);
            case Double number -> AttributeValue.of(number);
            case List<?> list -> AttributeValue.of(list.stream().map(SdkValues::attributeValueOf).toList());
            default -> throw new IllegalArgumentException("Unsupported OpenTelemetry attribute value: " + value);
        };
    }

    @SuppressWarnings("unchecked") // the type of a value says what it holds
    static AttributeValue valueOf(Value<?> value) {
        return switch (value.getType()) {
            case STRING -> AttributeValue.of((String) value.getValue());
            case BOOLEAN -> AttributeValue.of((Boolean) value.getValue());
            case LONG -> AttributeValue.of((Long) value.getValue());
            case DOUBLE -> AttributeValue.of((Double) value.getValue());
            case BYTES -> AttributeValue.of(bytesOf((ByteBuffer) value.getValue()));
            case ARRAY -> AttributeValue.of(
                    ((List<Value<?>>) value.getValue()).stream().map(SdkValues::valueOf).toList());
            case KEY_VALUE_LIST -> {
                var values = new LinkedHashMap<String, AttributeValue>();
                for (var entry : (List<KeyValue>) value.getValue()) {
                    values.put(entry.getKey(), valueOf(entry.getValue()));
                }
                yield AttributeValue.of(values);
            }
            case EMPTY -> AttributeValue.empty();
        };
    }

    /// The bytes that remain in `buffer`, whose position does not move.
    static byte[] bytesOf(ByteBuffer buffer) {
        var copy = new byte[buffer.remaining()];
        buffer.get(buffer.position(), copy);
        return copy;
    }

    /// Maps every item of a list, which is empty more often than not.
    static <S, V> List<V> mapped(List<S> items, Function<? super S, V> mapper) {
        return items.isEmpty() ? List.of() : items.stream().map(mapper).toList();
    }

    /// How many items the SDK dropped of `total` to keep `kept`.
    static int dropped(int total, int kept) {
        return Math.max(0, total - kept);
    }

    static String nullToEmpty(@Nullable String value) {
        return value == null ? "" : value;
    }
}
