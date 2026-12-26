package dev.nthings.otlp4j.model;

/// The id of a span within its trace: 64 bits, which text shows as 16 hexadecimal digits.
public record SpanId(long value) implements Comparable<SpanId> {

    /// Stands for a missing id. All bits of it are zero, which no valid id has.
    public static final SpanId NONE = new SpanId(0);

    /// Reads 16 hexadecimal digits. An empty text is no id.
    public static SpanId of(String hex) {
        return Ids.check("spanId", hex, 16) ? new SpanId(Ids.parse("spanId", hex, 0)) : NONE;
    }

    /// Whether this is [#NONE].
    public boolean isEmpty() {
        return value == 0;
    }

    @Override
    public int compareTo(SpanId other) {
        return Long.compareUnsigned(value, other.value);
    }

    /// The hexadecimal digits in lower case, or nothing for [#NONE].
    @Override
    public String toString() {
        return isEmpty() ? "" : Ids.hex(value);
    }
}
