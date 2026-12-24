package dev.nthings.otlp4j.components.sampling;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;

/// The trace state of a span, with the entry of OpenTelemetry apart from those of others. In
/// `ot=th:c;rv:6e6d1a75832a2f,vendor=x` its fields are the threshold `th` that the span was sampled with, and the
/// number `rv` that decides about its trace in place of the trace id.
///
/// See [the specification](https://opentelemetry.io/docs/specs/otel/trace/tracestate-handling/).
///
/// @param threshold  the threshold, or null when the span carries none that is valid
/// @param randomness the 14 hexadecimal digits of the number, or null when the span carries none that is valid
/// @param rest       the other fields of the entry, `rv` included
/// @param others     the entries of others
record OtelTraceState(
        @Nullable Threshold threshold, @Nullable String randomness, List<String> rest, List<String> others) {

    /// The most hexadecimal digits of a threshold, and the exact number of those of a random number: 56 bits.
    static final int MAX_DIGITS = 14;

    private static final OtelTraceState EMPTY = new OtelTraceState(null, null, List.of(), List.of());

    private static final int MAX_ENTRIES = 32;
    private static final int MAX_ENTRY_LENGTH = 256;
    private static final Pattern THRESHOLD = Pattern.compile("[0-9a-f]{1,14}");
    private static final Pattern RANDOMNESS = Pattern.compile("[0-9a-f]{14}");

    static OtelTraceState parse(String traceState) {
        if (traceState.isEmpty()) {
            return EMPTY;
        }
        Threshold threshold = null;
        String randomness = null;
        var rest = new ArrayList<String>();
        var others = new ArrayList<String>();
        for (var entry : traceState.split(",")) {
            var stripped = entry.strip();
            if (!stripped.startsWith("ot=")) {
                others.add(stripped);
                continue;
            }
            for (var field : stripped.substring("ot=".length()).split(";")) {
                if (field.startsWith("th:")) {
                    var digits = field.substring("th:".length());
                    threshold = THRESHOLD.matcher(digits).matches() ? Threshold.parse(digits) : null;
                    continue;
                }
                rest.add(field);
                if (field.startsWith("rv:")) {
                    var digits = field.substring("rv:".length());
                    randomness = RANDOMNESS.matcher(digits).matches() ? digits : null;
                }
            }
        }
        return new OtelTraceState(threshold, randomness, rest, others);
    }

    /// This trace state with another threshold, or without one. The changed entry goes first, as W3C Trace Context asks.
    OtelTraceState withThreshold(@Nullable Threshold replacement) {
        return new OtelTraceState(replacement, randomness, rest, others);
    }

    @Override
    public String toString() {
        var ours = String.join(";", rest);
        if (threshold != null) {
            var marked = "th:" + threshold + (ours.isEmpty() ? "" : ";" + ours);
            // Without the threshold the ratio is unknown, which is better than the old one.
            ours = marked.length() <= MAX_ENTRY_LENGTH ? marked : ours;
        }
        if (ours.isEmpty()) {
            return String.join(",", others);
        }
        // Of a list that is full, W3C Trace Context has the last entry make room.
        return Stream.concat(Stream.of("ot=" + ours), others.stream())
                .limit(MAX_ENTRIES)
                .collect(Collectors.joining(","));
    }
}
