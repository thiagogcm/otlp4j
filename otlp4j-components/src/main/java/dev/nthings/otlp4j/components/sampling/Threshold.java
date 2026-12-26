package dev.nthings.otlp4j.components.sampling;

import java.util.HexFormat;
import org.jspecify.annotations.Nullable;

/// The rejection threshold of a sampling ratio, as OpenTelemetry defines it in
/// [probability sampling](https://opentelemetry.io/docs/specs/otel/trace/tracestate-probability-sampling/): a trace is
/// kept when its randomness, a number of 56 bits, is not below the threshold. What a ratio keeps, every higher ratio
/// keeps too.
final class Threshold {

    /// Rejects no trace.
    static final Threshold NONE = new Threshold(0);

    private static final long RANGE = 1L << 4 * OtelTraceState.MAX_DIGITS;

    /// Rejects every trace.
    static final Threshold ALL = new Threshold(RANGE);

    /// The hexadecimal digits a threshold is rounded to, besides leading `f` digits. OpenTelemetry recommends four.
    private static final int PRECISION = 4;

    private final long value;

    /// The entry of a trace state that says no more than this threshold, null until it is asked for. Threads that race
    /// for it write the same.
    private @Nullable String traceState;

    private Threshold(long value) {
        this.value = value;
    }

    /// How many of the 2^56 possible numbers are rejected.
    long value() {
        return value;
    }

    /// The threshold that keeps `ratio` of all traces.
    ///
    /// @throws IllegalArgumentException when `ratio` is not above 0 and at most 1
    static Threshold of(double ratio) {
        if (!(ratio > 0 && ratio <= 1)) {
            throw new IllegalArgumentException("a sampling ratio must be above 0 and at most 1, got " + ratio);
        }
        if (ratio == 1) {
            return NONE;
        }
        // At least one number is kept, also for a ratio too small for 56 bits.
        var exact = RANGE - Math.max(1, Math.round(ratio * RANGE));
        // Sixteen times fewer traces take one more leading `f`.
        var leading = -(Math.getExponent(ratio) + 1) / 4;
        var roundedBits = 4 * Math.max(0, OtelTraceState.MAX_DIGITS - PRECISION - leading);
        var half = 1L << roundedBits >> 1;
        return new Threshold((exact + half) >> roundedBits << roundedBits);
    }

    /// As [#of], and [#ALL] for a ratio of 0.
    static Threshold ofShare(double ratio) {
        return ratio == 0 ? ALL : of(ratio);
    }

    boolean keeps(long randomness) {
        return randomness >= value;
    }

    /// Reads the digits that [#traceState] writes, which are 1 to 14.
    ///
    /// @return null when `text` has something else from `from` to `to`
    static @Nullable Threshold parse(String text, int from, int to) {
        var count = to - from;
        if (count < 1 || count > OtelTraceState.MAX_DIGITS) {
            return null;
        }
        var number = OtelTraceState.hex(text, from, to);
        return number == OtelTraceState.NONE
                ? null
                : new Threshold(number << 4 * (OtelTraceState.MAX_DIGITS - count));
    }

    /// The trace state of a span that carries nothing but this threshold, such as `ot=th:c` for a ratio of 25%. The
    /// hexadecimal digits are without trailing zeros.
    String traceState() {
        var known = traceState;
        if (known == null) {
            var digits = HexFormat.of().toHexDigits(value, OtelTraceState.MAX_DIGITS);
            var end = digits.length();
            while (end > 1 && digits.charAt(end - 1) == '0') {
                end--;
            }
            known = "ot=th:" + digits.substring(0, end);
            traceState = known;
        }
        return known;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Threshold threshold && threshold.value == value;
    }

    @Override
    public int hashCode() {
        return Long.hashCode(value);
    }

    @Override
    public String toString() {
        return traceState();
    }
}
