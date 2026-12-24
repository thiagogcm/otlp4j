package dev.nthings.otlp4j.components.sampling;

import java.util.HexFormat;

/// The rejection threshold of a sampling ratio, as OpenTelemetry defines it in
/// [probability sampling](https://opentelemetry.io/docs/specs/otel/trace/tracestate-probability-sampling/): a trace is
/// kept when its randomness, a number of 56 bits, is not below the threshold. What a ratio keeps, every higher ratio
/// keeps too.
///
/// @param value how many of the 2^56 possible numbers are rejected
record Threshold(long value) {

    /// Rejects no trace.
    static final Threshold NONE = new Threshold(0);

    private static final long RANGE = 1L << 4 * OtelTraceState.MAX_DIGITS;

    /// Rejects every trace.
    static final Threshold ALL = new Threshold(RANGE);

    /// The hexadecimal digits a threshold is rounded to, besides leading `f` digits. OpenTelemetry recommends four.
    private static final int PRECISION = 4;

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

    /// Reads what [#toString] writes.
    ///
    /// @param digits 1 to 14 hexadecimal digits
    static Threshold parse(String digits) {
        return new Threshold(
                HexFormat.fromHexDigitsToLong(digits) << 4 * (OtelTraceState.MAX_DIGITS - digits.length()));
    }

    /// The hexadecimal digits without trailing zeros, such as `c` for a ratio of 25%.
    @Override
    public String toString() {
        var digits = HexFormat.of().toHexDigits(value, OtelTraceState.MAX_DIGITS);
        var end = digits.length();
        while (end > 1 && digits.charAt(end - 1) == '0') {
            end--;
        }
        return digits.substring(0, end);
    }
}
