package dev.nthings.otlp4j.model;

/// The id of a trace: 128 bits, which text shows as 32 hexadecimal digits.
///
/// @param high the first 64 bits
/// @param low  the last 64 bits
public record TraceId(long high, long low) implements Comparable<TraceId> {

    /// Stands for a missing id. All bits of it are zero, which no valid id has.
    public static final TraceId NONE = new TraceId(0, 0);

    /// Reads 32 hexadecimal digits. An empty text is no id.
    public static TraceId of(String hex) {
        return Ids.check("traceId", hex, 32)
                ? new TraceId(Ids.parse("traceId", hex, 0), Ids.parse("traceId", hex, 16))
                : NONE;
    }

    /// Whether this is [#NONE].
    public boolean isEmpty() {
        return high == 0 && low == 0;
    }

    @Override
    public int compareTo(TraceId other) {
        var order = Long.compareUnsigned(high, other.high);
        return order != 0 ? order : Long.compareUnsigned(low, other.low);
    }

    /// The hexadecimal digits in lower case, or nothing for [#NONE].
    @Override
    public String toString() {
        return isEmpty() ? "" : Ids.hex(high) + Ids.hex(low);
    }
}
