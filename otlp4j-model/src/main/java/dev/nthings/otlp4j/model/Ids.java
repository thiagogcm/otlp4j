package dev.nthings.otlp4j.model;

import java.util.HexFormat;
import java.util.Objects;

/// Reads and writes ids as hexadecimal text.
final class Ids {

    private static final HexFormat HEX = HexFormat.of();
    private static final int DIGITS_PER_LONG = 16;

    private Ids() {}

    /// Checks the length of an id.
    ///
    /// @param name what to call it in a message
    /// @return whether there is an id, which an empty text is not
    static boolean check(String name, String hex, int length) {
        Objects.requireNonNull(hex, name);
        if (!hex.isEmpty() && hex.length() != length) {
            throw new IllegalArgumentException(
                    name + " must be " + length + " hex characters (or empty), got length " + hex.length());
        }
        return !hex.isEmpty();
    }

    /// Reads the 64 bits whose digits start at `from`.
    static long parse(String name, String hex, int from) {
        try {
            return HexFormat.fromHexDigitsToLong(hex, from, from + DIGITS_PER_LONG);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be hex: " + e.getMessage(), e);
        }
    }

    static String hex(long bits) {
        return HEX.toHexDigits(bits);
    }
}
