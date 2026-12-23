package dev.nthings.otlp4j.components.routing;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import java.util.Objects;

/// The configuration of the [FilterProcessorFactory].
///
/// @param include what a resource group must match to be kept
/// @param exclude what discards a resource group that `include` matches
public record FilterConfig(MatchSpec include, MatchSpec exclude) implements ComponentConfig {

    /// Rejects nulls.
    public FilterConfig {
        Objects.requireNonNull(include, "include");
        Objects.requireNonNull(exclude, "exclude");
    }

    /// Keeps everything.
    public static FilterConfig defaults() {
        return keep(MatchSpec.all());
    }

    /// Keeps what `match` matches.
    public static FilterConfig keep(MatchSpec match) {
        return new FilterConfig(match, MatchSpec.none());
    }
}
