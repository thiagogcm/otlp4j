package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Predicate;

/// Conditions for a [TraceRule]. Combine them with [Predicate#and], [Predicate#or], and [Predicate#negate].
public final class TraceMatch {

    private TraceMatch() {}

    /// A span has the status `ERROR`.
    public static Predicate<TracesData> hasError() {
        return anySpan(span -> span.status().code() == Span.Status.Code.ERROR);
    }

    /// At least `duration` passes from the start of the first span to the end of the last one.
    public static Predicate<TracesData> lastsAtLeast(Duration duration) {
        var nanos = duration.toNanos();
        return trace -> {
            var start = Long.MAX_VALUE;
            var end = Long.MIN_VALUE;
            for (var resource : trace.resourceSpans()) {
                for (var scope : resource.scopeSpans()) {
                    for (var span : scope.spans()) {
                        start = Math.min(start, span.startEpochNanos());
                        end = Math.max(end, span.endEpochNanos());
                    }
                }
            }
            // Without spans the start is still after the end.
            return start <= end && end - start >= nanos;
        };
    }

    /// One span or more meets `condition`.
    public static Predicate<TracesData> anySpan(Predicate<? super Span> condition) {
        Objects.requireNonNull(condition, "condition");
        return trace -> {
            for (var resource : trace.resourceSpans()) {
                for (var scope : resource.scopeSpans()) {
                    for (var span : scope.spans()) {
                        if (condition.test(span)) {
                            return true;
                        }
                    }
                }
            }
            return false;
        };
    }

    /// A span comes from a resource whose attribute `key` is the string `value`, such as a service by its
    /// `service.name`.
    public static Predicate<TracesData> resourceAttribute(String key, String value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        return trace -> {
            for (var group : trace.resourceSpans()) {
                if (value.equals(group.resource().attributes().getString(key))) {
                    return true;
                }
            }
            return false;
        };
    }
}
