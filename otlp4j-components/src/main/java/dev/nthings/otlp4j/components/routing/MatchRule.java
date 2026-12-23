package dev.nthings.otlp4j.components.routing;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Attributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/// Conditions that must all hold. A rule without conditions matches everything.
///
/// Conditions on resource attributes are tested against each resource group of a payload on its own, so
/// they can hold for some groups and not for others. Those on client headers and on the batch hold for the
/// whole payload or not at all. Only a condition on the batch decodes the payload.
public final class MatchRule {

    private static final MatchRule MATCH_ALL = builder().build();

    /// A condition on the string that goes by `key`.
    private record Condition(String key, Predicate<String> value) {

        private Condition {
            if (key.isBlank()) {
                throw new IllegalArgumentException("a condition needs a key");
            }
        }
    }

    private final List<Condition> resourceAttributes;
    private final List<Condition> headers;
    private final @Nullable Predicate<Object> domainPredicate;

    private MatchRule(Builder builder) {
        this.resourceAttributes = List.copyOf(builder.resourceAttributes);
        this.headers = List.copyOf(builder.headers);
        this.domainPredicate = builder.domainPredicate;
    }

    /// Matches everything.
    public static MatchRule matchAll() {
        return MATCH_ALL;
    }

    /// Starts a rule without conditions.
    public static Builder builder() {
        return new Builder();
    }

    boolean matchesHeaders(ClientMetadata client) {
        return headers.stream().allMatch(
                condition -> client.header(condition.key()).stream().anyMatch(condition.value()));
    }

    private boolean matchesResource(Attributes resource) {
        for (var condition : resourceAttributes) {
            var value = resource.getString(condition.key());
            if (value == null || !condition.value().test(value)) {
                return false;
            }
        }
        return true;
    }

    /// The test for the resource groups of `payload`, headers aside. It tests the batch at most once, and
    /// only when a resource group meets the other conditions.
    Predicate<Attributes> matcher(Payload<?> payload) {
        if (domainPredicate == null) {
            return this::matchesResource;
        }
        return new Predicate<>() {

            private @Nullable Boolean batchMatches;

            @Override
            public boolean test(Attributes resource) {
                if (!matchesResource(resource)) {
                    return false;
                }
                if (batchMatches == null) {
                    batchMatches = domainPredicate.test(payload.data());
                }
                return batchMatches;
            }
        };
    }

    /// Collects the conditions of a rule.
    public static final class Builder {

        private final List<Condition> resourceAttributes = new ArrayList<>();
        private final List<Condition> headers = new ArrayList<>();
        private @Nullable Predicate<Object> domainPredicate;

        private Builder() {}

        /// Requires the resource attribute `key` to be the string `value`.
        public Builder resourceAttribute(String key, String value) {
            resourceAttributes.add(new Condition(key, exactly(value)));
            return this;
        }

        /// Requires the resource attribute `key` to be a string that `pattern` matches as a whole.
        public Builder resourceAttributeRegex(String key, String pattern) {
            resourceAttributes.add(new Condition(key, matching(pattern)));
            return this;
        }

        /// Requires a client header `key`, in any case, with the value `value` among its values.
        public Builder header(String key, String value) {
            headers.add(new Condition(key, exactly(value)));
            return this;
        }

        /// Requires a client header `key`, in any case, with a value that `pattern` matches as a whole.
        public Builder headerRegex(String key, String pattern) {
            headers.add(new Condition(key, matching(pattern)));
            return this;
        }

        /// Requires `predicate` to accept the batch, which decodes the payload.
        public Builder domainPredicate(Predicate<Object> predicate) {
            domainPredicate = Objects.requireNonNull(predicate, "predicate");
            return this;
        }

        /// Builds the rule.
        public MatchRule build() {
            return new MatchRule(this);
        }

        private static Predicate<String> exactly(String value) {
            return Objects.requireNonNull(value, "value")::equals;
        }

        private static Predicate<String> matching(String pattern) {
            return Pattern.compile(pattern).asMatchPredicate();
        }
    }
}
