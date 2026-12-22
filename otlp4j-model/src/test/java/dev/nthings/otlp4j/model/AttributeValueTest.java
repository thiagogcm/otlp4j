package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.model.AttributeValue.BytesValue;
import dev.nthings.otlp4j.model.AttributeValue.KeyValueListValue;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Attribute values isolate their source arrays and maps, and [BytesValue] compares by content.
@DisplayName("AttributeValue")
class AttributeValueTest {

    @DisplayName("BytesValue defensively copies the constructor input")
    @Test
    void bytesValueDefensivelyCopiesTheInputArrayOnConstruction() {
        var source = new byte[] {1, 2, 3};
        var value = new BytesValue(source);

        source[0] = 99;

        assertThat(value.value())
                .as("mutating the constructor input must not affect the wrapped array")
                .containsExactly(1, 2, 3);
    }

    @DisplayName("BytesValue.value() returns a fresh copy each call")
    @Test
    void bytesValueAccessorReturnsAFreshCopyEachCall() {
        var value = new BytesValue(new byte[] {1, 2, 3});

        var first = value.value();
        first[0] = 99;

        assertThat(value.value())
                .as("mutating the array returned by value() must not affect the record")
                .containsExactly(1, 2, 3);
        assertThat(value.value()).isNotSameAs(value.value());
    }

    @DisplayName("BytesValue equals compares content not reference")
    @Test
    void bytesValueEqualsComparesContentNotReference() {
        var a = new BytesValue(new byte[] {1, 2, 3});
        var b = new BytesValue(new byte[] {1, 2, 3});
        var c = new BytesValue(new byte[] {1, 2, 4});

        assertThat(a).isEqualTo(b).hasSameHashCodeAs(b).isNotEqualTo(c);
    }

    @DisplayName("of(Map) copies its input and preserves iteration order")
    @Test
    void ofMapCopiesItsInputAndPreservesIterationOrder() {
        var source = new LinkedHashMap<String, AttributeValue>();
        source.put("z", AttributeValue.of("1"));
        source.put("a", AttributeValue.of("2"));
        source.put("m", AttributeValue.of("3"));
        var value = (KeyValueListValue) AttributeValue.of(source);

        source.put("leaked", AttributeValue.of("4"));

        assertThat(value.values()).containsOnlyKeys("z", "a", "m");
        assertThat(value.values().keySet())
                .as("of(Map) must preserve the source iteration order")
                .containsExactly("z", "a", "m");
    }
}
