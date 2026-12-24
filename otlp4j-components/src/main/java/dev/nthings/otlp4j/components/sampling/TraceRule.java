package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.model.TracesData;
import java.util.Objects;
import java.util.function.Predicate;

/// A rule of a [TailSampler]: how much to keep of the traces that meet a condition.
///
/// [TraceMatch] has common conditions. Any function of the spans of a trace is one too:
///
/// ```java
/// TraceRule.keep("large", trace -> trace.spanCount() > 500)
/// ```
///
/// Conditions run while the sampler decides, one trace after another, so they must not wait for anything. A condition
/// that throws counts as not met.
///
/// @param name      names the rule in the metrics
/// @param ratio     the share to keep of the traces that meet the condition, from 0 to 1. It counts as in
///                  [ProbabilitySampler]
/// @param condition gets the spans of a trace that have arrived, with their resources and scopes
public record TraceRule(String name, double ratio, Predicate<? super TracesData> condition) {

    /// @throws IllegalArgumentException for a blank name or a ratio out of range
    public TraceRule {
        Objects.requireNonNull(condition, "condition");
        if (name.isBlank()) {
            throw new IllegalArgumentException("a rule needs a name");
        }
        Threshold.ofShare(ratio);
    }

    /// Keeps every trace that meets the condition.
    public static TraceRule keep(String name, Predicate<? super TracesData> condition) {
        return keep(name, 1, condition);
    }

    /// Keeps `ratio` of the traces that meet the condition, and drops the others.
    public static TraceRule keep(String name, double ratio, Predicate<? super TracesData> condition) {
        return new TraceRule(name, ratio, condition);
    }

    /// Drops every trace that meets the condition.
    public static TraceRule drop(String name, Predicate<? super TracesData> condition) {
        return keep(name, 0, condition);
    }
}
