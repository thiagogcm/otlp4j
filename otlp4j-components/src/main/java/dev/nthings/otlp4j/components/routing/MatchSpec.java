package dev.nthings.otlp4j.components.routing;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Attributes;
import java.util.List;
import java.util.function.Predicate;

/// Alternative [MatchRule]s. It matches a resource group when any of them does.
public final class MatchSpec {

    private static final MatchSpec NONE = new MatchSpec(List.of());
    private static final MatchSpec ALL = new MatchSpec(List.of(MatchRule.matchAll()));

    private final List<MatchRule> rules;

    private MatchSpec(List<MatchRule> rules) {
        this.rules = rules;
    }

    /// Matches nothing.
    public static MatchSpec none() {
        return NONE;
    }

    /// Matches everything.
    public static MatchSpec all() {
        return ALL;
    }

    /// Matches what any of `rules` matches.
    public static MatchSpec of(MatchRule... rules) {
        return new MatchSpec(List.of(rules));
    }

    /// The test for the resource groups of one payload, by their attributes. It is for one thread.
    Predicate<Attributes> matcher(Payload<?> payload, ConsumeContext context) {
        var candidates = rules.stream()
                .filter(rule -> rule.matchesHeaders(context.metadata()))
                .map(rule -> rule.matcher(payload))
                .toList();
        return resource -> candidates.stream().anyMatch(candidate -> candidate.test(resource));
    }
}
