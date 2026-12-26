package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("Attributes")
class AttributesTest {

    @DisplayName("putAll copies from Attributes and from a Map, overwriting keys")
    @Test
    void putAllCopiesFromAttributesAndFromAMapOverwritingKeys() {
        var fromAttributes = Attributes.builder().put("a", "1").put("shared", "from-attrs").build();
        var fromMap = Map.of("b", AttributeValue.of("2"), "shared", AttributeValue.of("from-map"));

        var merged = Attributes.builder()
                .put("shared", "original")
                .putAll(fromAttributes)
                .putAll(fromMap)
                .build();

        assertThat(merged.getString("a")).isEqualTo("1");
        assertThat(merged.getString("b")).isEqualTo("2");
        assertThat(merged.getString("shared")).isEqualTo("from-map");
    }

    @DisplayName("few attributes and many behave like a map that keeps its order")
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 5, 31, 32, 33, 34, 500})
    void behavesLikeAMap(int size) {
        var expected = new LinkedHashMap<String, AttributeValue>();
        var builder = Attributes.builder();
        for (var i = 0; i < size; i++) {
            expected.put("key-" + i, AttributeValue.of(i));
            builder.put("key-" + i, i);
        }
        assertSame(builder.build(), expected);

        // Every third is replaced, half of them after others have been built from the same builder.
        for (var i = 0; i < size; i += 3) {
            expected.put("key-" + i, AttributeValue.of("changed"));
            builder.put("key-" + i, "changed");
            if (i == size / 2) {
                builder.build();
            }
        }
        var changed = builder.build();
        assertSame(changed, expected);

        assertSame(changed.with("another", true), with(expected, "another", AttributeValue.of(true)));
        for (var i = 0; i < size; i += 7) {
            var removed = new LinkedHashMap<>(expected);
            removed.remove("key-" + i);
            assertSame(changed.without("key-" + i), removed);
        }
        assertSame(changed, expected);
    }

    private static Map<String, AttributeValue> with(
            Map<String, AttributeValue> map, String key, AttributeValue value) {
        var copy = new LinkedHashMap<>(map);
        copy.put(key, value);
        return copy;
    }

    private static void assertSame(Attributes attributes, Map<String, AttributeValue> expected) {
        assertThat(attributes.asMap()).isEqualTo(expected);
        assertThat(attributes.keys()).containsExactlyElementsOf(expected.keySet());
        assertThat(attributes).isEqualTo(Attributes.of(expected));
        assertThat(attributes.size()).isEqualTo(expected.size());
        assertThat(attributes.isEmpty()).isEqualTo(expected.isEmpty());
        assertThat(attributes.contains("absent")).isFalse();
        assertThat(attributes.get("absent")).isNull();
        expected.forEach((key, value) -> {
            assertThat(attributes.get(key)).isEqualTo(value);
            assertThat(attributes.contains(key)).isTrue();
        });
        var visited = new LinkedHashMap<String, AttributeValue>();
        attributes.forEach(visited::put);
        assertThat(visited).containsExactlyEntriesOf(expected);
        for (var i = 0; i < attributes.size(); i++) {
            assertThat(attributes.value(i)).isEqualTo(attributes.get(attributes.key(i)));
        }
    }

    @DisplayName("equality ignores the order but nothing else")
    @Test
    void equality() {
        var attributes = Attributes.of("a", "1").with("b", "2");

        assertThat(attributes).isEqualTo(Attributes.of("b", "2").with("a", "1"))
                .hasSameHashCodeAs(Attributes.of("b", "2").with("a", "1"))
                .isNotEqualTo(Attributes.of("a", "1"))
                .isNotEqualTo(Attributes.of("a", "2").with("b", "1"))
                .isNotEqualTo(Attributes.of("a", "1").with("c", "2"));
    }

    @DisplayName("a builder that goes on after building does not change what it built")
    @Test
    void buildersCanGoOn() {
        var builder = Attributes.builder().put("a", "1");
        var first = builder.build();
        var second = builder.put("a", "2").put("b", "3").build();
        var third = first.toBuilder().put("c", "4").build();

        assertThat(first.asMap()).isEqualTo(Map.of("a", AttributeValue.of("1")));
        assertThat(second.asMap()).isEqualTo(Map.of("a", AttributeValue.of("2"), "b", AttributeValue.of("3")));
        assertThat(third.asMap()).isEqualTo(Map.of("a", AttributeValue.of("1"), "c", AttributeValue.of("4")));
    }
}
