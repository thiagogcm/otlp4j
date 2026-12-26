package dev.nthings.otlp4j.model;

/// What the value of a [NumberPoint] or an [Exemplar] is.
public enum NumberType {

    /// There is no value, because the sender set neither an integer nor a double.
    NONE,
    LONG,
    DOUBLE;

    /// Checks a value.
    ///
    /// @param bits an integer, or a double as [Double#doubleToRawLongBits]
    static void check(NumberType type, long bits) {
        if (type == NONE && bits != 0) {
            throw new IllegalArgumentException("bits must be 0 when there is no value, got " + bits);
        }
    }

    long longValue(long bits) {
        return this == DOUBLE ? (long) Double.longBitsToDouble(bits) : bits;
    }

    double doubleValue(long bits) {
        return this == DOUBLE ? Double.longBitsToDouble(bits) : bits;
    }

    String text(long bits) {
        return switch (this) {
            case NONE -> "none";
            case LONG -> Long.toString(bits);
            case DOUBLE -> Double.toString(doubleValue(bits));
        };
    }
}
