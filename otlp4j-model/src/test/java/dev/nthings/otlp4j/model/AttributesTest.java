package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayName("Attributes")
class AttributesTest {

    @DisplayName("toBuilder pre-populates, then put adds and overrides")
    @Test
    void toBuilderPrePopulatesThenPutAddsAndOverrides() {
        var base = Attributes.builder().put("keep", "v").put("override", "old").build();

        var derived = base.toBuilder()
                .put("override", "new")
                .put("added", "x")
                .build();

        assertThat(derived.getString("keep")).isEqualTo("v");
        assertThat(derived.getString("override")).isEqualTo("new");
        assertThat(derived.getString("added")).isEqualTo("x");
        assertThat(base.getString("override"))
                .as("toBuilder must not mutate the source attributes")
                .isEqualTo("old");
    }

    @DisplayName("with adds or replaces one attribute across every overload, leaving the source intact")
    @Test
    void withAddsOrReplacesOneAttribute() {
        var base = Attributes.builder().put("keep", "v").put("override", "old").build();

        var derived = base.with("override", "new")
                .with("explicit", AttributeValue.of("e"))
                .with("long", 10L)
                .with("double", 2.5)
                .with("bool", true);

        assertThat(derived.getString("keep")).isEqualTo("v");
        assertThat(derived.getString("override")).isEqualTo("new");
        assertThat(derived.get("explicit")).isEqualTo(AttributeValue.of("e"));
        assertThat(derived.get("long")).isEqualTo(AttributeValue.of(10L));
        assertThat(derived.get("double")).isEqualTo(AttributeValue.of(2.5));
        assertThat(derived.get("bool")).isEqualTo(AttributeValue.of(true));
        assertThat(base.getString("override"))
                .as("with must not mutate the source attributes")
                .isEqualTo("old");
        assertThat(base.contains("explicit")).isFalse();
    }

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

    @DisplayName("builder preserves insertion order")
    @Test
    void builderPreservesInsertionOrder() {
        var attributes = Attributes.builder()
                .put("z", "1")
                .put("a", "2")
                .put("m", "3")
                .build();

        assertThat(attributes.keys()).containsExactly("z", "a", "m");
    }

    @DisplayName("of(Map) copies its input so later mutation does not leak in")
    @Test
    void ofMapCopiesItsInputSoLaterMutationDoesNotLeakIn() {
        var source = new LinkedHashMap<String, AttributeValue>();
        source.put("key", AttributeValue.of("value"));
        var attributes = Attributes.of(source);

        source.put("leaked", AttributeValue.of("nope"));

        assertThat(attributes.contains("leaked")).isFalse();
        assertThat(attributes.keys()).containsExactly("key");
    }

    @DisplayName("of(Map) preserves iteration order")
    @Test
    void ofMapPreservesIterationOrder() {
        var source = new LinkedHashMap<String, AttributeValue>();
        source.put("third", AttributeValue.of("3"));
        source.put("first", AttributeValue.of("1"));
        source.put("second", AttributeValue.of("2"));

        assertThat(Attributes.of(source).keys()).containsExactly("third", "first", "second");
    }

    @DisplayName("getString returns null for absent or non-string values")
    @Test
    void getStringReturnsTheStringWhenPresentAndNullWhenAbsentOrNotAString() {
        var attributes = Attributes.builder()
                .put("string", "hello")
                .put("number", 5L)
                .build();

        assertThat(attributes.getString("string")).isEqualTo("hello");
        assertThat(attributes.getString("absent")).isNull();
        assertThat(attributes.getString("number"))
                .as("getString must return null for a present-but-non-string value")
                .isNull();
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
        assertThat(attributes.asMap()).isEqualTo(expected).hasSameHashCodeAs(expected);
        assertThat(attributes.keys()).containsExactlyElementsOf(expected.keySet());
        assertThat(attributes).hasSameHashCodeAs(expected).isEqualTo(Attributes.of(expected))
                .hasToString("Attributes" + expected);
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
            assertThat(attributes.value(i)).isSameAs(attributes.get(attributes.key(i)));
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

    @DisplayName("the views cannot be modified")
    @Test
    void views() {
        var attributes = Attributes.of("a", "1");

        assertThatThrownBy(() -> attributes.asMap().put("b", AttributeValue.of("2")))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> attributes.asMap().remove("a")).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> attributes.keys().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> attributes.asMap().entrySet().iterator().next().setValue(AttributeValue.of("2")))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @DisplayName("keys that were chosen to collide do not make it slow")
    @Test
    void collidingKeys() {
        // "Aa" and "BB" have the same hash code, and so have all strings made of them.
        var keys = List.of("");
        for (var i = 0; i < 15; i++) {
            keys = keys.stream().flatMap(key -> Stream.of(key + "Aa", key + "BB")).toList();
        }
        var builder = Attributes.builder();
        var chosen = keys;

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            chosen.forEach(key -> builder.put(key, key));
            var attributes = builder.build();
            assertThat(chosen).allMatch(key -> key.equals(attributes.getString(key)));
        });
    }
}
