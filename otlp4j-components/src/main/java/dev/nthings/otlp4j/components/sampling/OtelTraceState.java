package dev.nthings.otlp4j.components.sampling;

import org.jspecify.annotations.Nullable;

/// The trace state of a span, with what the entry of OpenTelemetry in it says. In
/// `ot=th:c;rv:6e6d1a75832a2f,vendor=x` its fields are the threshold `th` that the span was sampled with, and the
/// number `rv` that decides about its trace in place of the trace id.
///
/// See [the specification](https://opentelemetry.io/docs/specs/otel/trace/tracestate-handling/).
///
/// @param text       the trace state as it is
/// @param threshold  the threshold, or null when the span carries none that is valid
/// @param randomness the number, or [#NONE] when the span carries none that is valid
/// @param rest       the other fields of the entry, `rv` included
record OtelTraceState(String text, @Nullable Threshold threshold, long randomness, String rest) {

    /// The most hexadecimal digits of a threshold, and the exact number of those of a random number: 56 bits.
    static final int MAX_DIGITS = 14;

    /// Stands for a number that is missing or not valid.
    static final long NONE = -1;

    private static final OtelTraceState EMPTY = new OtelTraceState("", null, NONE, "");

    private static final String KEY = "ot=";
    private static final String THRESHOLD = "th:";
    private static final String RANDOMNESS = "rv:";

    private static final int MAX_ENTRIES = 32;
    private static final int MAX_ENTRY_LENGTH = 256;

    static OtelTraceState parse(String text) {
        if (text.isEmpty()) {
            return EMPTY;
        }
        if (!text.contains(KEY)) {
            return new OtelTraceState(text, null, NONE, "");
        }
        Threshold threshold = null;
        var randomness = NONE;
        var rest = "";
        for (int from = 0, end; from < text.length(); from = end + 1) {
            end = endOf(text, ',', from, text.length());
            var start = skipSpace(text, from, end);
            if (!text.startsWith(KEY, start)) {
                continue;
            }
            var last = skipSpaceBefore(text, start, end);
            for (int field = start + KEY.length(), after; field < last; field = after + 1) {
                after = endOf(text, ';', field, last);
                if (text.startsWith(THRESHOLD, field)) {
                    threshold = Threshold.parse(text, field + THRESHOLD.length(), after);
                    continue;
                }
                if (text.startsWith(RANDOMNESS, field)) {
                    var digits = field + RANDOMNESS.length();
                    randomness = after - digits == MAX_DIGITS ? hex(text, digits, after) : NONE;
                }
                var other = text.substring(field, after);
                rest = rest.isEmpty() ? other : rest + ";" + other;
            }
        }
        return new OtelTraceState(text, threshold, randomness, rest);
    }

    /// The text of this trace state with another threshold, or without one. The changed entry goes first, as W3C Trace
    /// Context asks.
    String withThreshold(@Nullable Threshold replacement) {
        if (text.isEmpty()) {
            return replacement == null ? "" : replacement.traceState();
        }
        var changed = new StringBuilder(text.length() + THRESHOLD.length() + KEY.length() + MAX_DIGITS + 2);
        if (replacement != null) {
            changed.append(replacement.traceState());
            if (!rest.isEmpty()) {
                changed.append(';').append(rest);
            }
        }
        // Without the threshold the ratio is unknown, which is better than the old one.
        if (!rest.isEmpty() && (replacement == null || changed.length() - KEY.length() > MAX_ENTRY_LENGTH)) {
            changed.setLength(0);
            changed.append(KEY).append(rest);
        }
        // Of a list that is full, W3C Trace Context has the last entry make room.
        var entries = changed.isEmpty() ? 0 : 1;
        for (int from = 0, end; from < text.length() && entries < MAX_ENTRIES; from = end + 1) {
            end = endOf(text, ',', from, text.length());
            var start = skipSpace(text, from, end);
            if (start == end || text.startsWith(KEY, start)) {
                continue;
            }
            if (entries++ > 0) {
                changed.append(',');
            }
            changed.append(text, start, skipSpaceBefore(text, start, end));
        }
        return changed.toString();
    }

    /// Reads a number in lower case hexadecimal digits, or [#NONE] when there are others.
    static long hex(String text, int from, int to) {
        var number = 0L;
        for (var i = from; i < to; i++) {
            var digit = text.charAt(i);
            if (digit >= '0' && digit <= '9') {
                number = number << 4 | digit - '0';
            } else if (digit >= 'a' && digit <= 'f') {
                number = number << 4 | digit - 'a' + 10;
            } else {
                return NONE;
            }
        }
        return number;
    }

    private static int endOf(String text, char separator, int from, int limit) {
        var end = text.indexOf(separator, from, limit);
        return end < 0 ? limit : end;
    }

    private static int skipSpace(String text, int from, int end) {
        while (from < end && Character.isWhitespace(text.charAt(from))) {
            from++;
        }
        return from;
    }

    private static int skipSpaceBefore(String text, int start, int end) {
        while (end > start && Character.isWhitespace(text.charAt(end - 1))) {
            end--;
        }
        return end;
    }
}
