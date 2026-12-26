package dev.nthings.otlp4j.components.routing;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Locale;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/// A condition on telemetry, for a [ResourceFilter].
///
/// ```java
/// var urgent = Match.header("x-priority", "high")
///         .or(Match.resourceAttribute("deployment.environment.name", "production"));
/// ```
///
/// A condition on resource attributes is tested against each resource group of a payload on its own, so it can hold for
/// some groups and not for others. One on client headers or on the batch holds for the whole payload or not at all. Only
/// a condition on the batch decodes the payload, and it does so when the conditions before it leave the matter open.
public final class Match {

    /// Prepares the condition for one payload.
    @FunctionalInterface
    private interface Condition {

        /// The test for the resource groups of `payload`, by their attributes. It is for one thread. When the
        /// attributes do not matter it is [#ALL] or [#NONE].
        Predicate<Attributes> on(ConsumeContext context, Payload<?> payload);
    }

    /// Holds for every resource group.
    static final Predicate<Attributes> ALL = _ -> true;

    /// Holds for no resource group.
    static final Predicate<Attributes> NONE = _ -> false;

    private final Condition condition;

    private Match(Condition condition) {
        this.condition = condition;
    }

    /// The resource attribute `key` is the string `value`.
    public static Match resourceAttribute(String key, String value) {
        return resource(key, exactly(value));
    }

    /// The resource attribute `key` is a string that the regular expression `pattern` matches as a whole.
    public static Match resourceAttributeRegex(String key, String pattern) {
        return resource(key, matching(pattern));
    }

    /// The client sent a header `key`, in any case, with `value` among its values.
    public static Match header(String key, String value) {
        return anyHeader(key, exactly(value));
    }

    /// The client sent a header `key`, in any case, with a value that the regular expression `pattern` matches as a
    /// whole.
    public static Match headerRegex(String key, String pattern) {
        return anyHeader(key, matching(pattern));
    }

    /// The batch satisfies `predicate`, which is tested at most once for each payload.
    public static Match batch(Predicate<? super SignalData> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return new Match((_, payload) -> new Predicate<>() {

            private @Nullable Boolean matches;

            @Override
            public boolean test(Attributes resource) {
                if (matches == null) {
                    matches = predicate.test(payload.data());
                }
                return matches;
            }
        });
    }

    /// Both conditions hold.
    public Match and(Match other) {
        Objects.requireNonNull(other, "other");
        return new Match((context, payload) -> {
            var first = on(context, payload);
            if (first == NONE) {
                return NONE;
            }
            var second = other.on(context, payload);
            return first == ALL || second == NONE ? second : second == ALL ? first : first.and(second);
        });
    }

    /// At least one of the conditions holds.
    public Match or(Match other) {
        Objects.requireNonNull(other, "other");
        return new Match((context, payload) -> {
            var first = on(context, payload);
            if (first == ALL) {
                return ALL;
            }
            var second = other.on(context, payload);
            return first == NONE || second == ALL ? second : second == NONE ? first : first.or(second);
        });
    }

    /// The condition does not hold.
    public Match negate() {
        return new Match((context, payload) -> {
            var condition = on(context, payload);
            return condition == ALL ? NONE : condition == NONE ? ALL : condition.negate();
        });
    }

    Predicate<Attributes> on(ConsumeContext context, Payload<?> payload) {
        return condition.on(context, payload);
    }

    private static Match resource(String key, Predicate<String> value) {
        requireKey(key);
        return new Match((_, _) -> resource -> {
            var actual = resource.getString(key);
            return actual != null && value.test(actual);
        });
    }

    private static Match anyHeader(String key, Predicate<String> value) {
        requireKey(key);
        var name = key.toLowerCase(Locale.ROOT);
        return new Match((context, _) -> {
            for (var sent : context.metadata().header(name)) {
                if (value.test(sent)) {
                    return ALL;
                }
            }
            return NONE;
        });
    }

    private static void requireKey(String key) {
        if (key.isBlank()) {
            throw new IllegalArgumentException("a condition needs a key");
        }
    }

    private static Predicate<String> exactly(String value) {
        return Objects.requireNonNull(value, "value")::equals;
    }

    private static Predicate<String> matching(String pattern) {
        return Pattern.compile(pattern).asMatchPredicate();
    }
}
