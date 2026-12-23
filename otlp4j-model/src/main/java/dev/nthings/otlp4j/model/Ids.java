package dev.nthings.otlp4j.model;

import java.util.HexFormat;
import java.util.Objects;

/// Checks of the id and flag fields. An id is empty when absent.
final class Ids {

    static final int TRACE_ID_HEX_LENGTH = 32;
    static final int SPAN_ID_HEX_LENGTH = 16;
    static final int PROFILE_ID_HEX_LENGTH = 32;

    private static final long UINT32_MAX = 0xFFFF_FFFFL;

    private Ids() {}

    static String traceId(String value) {
        return hexId(value, "traceId", TRACE_ID_HEX_LENGTH);
    }

    static String spanId(String value) {
        return hexId(value, "spanId", SPAN_ID_HEX_LENGTH);
    }

    static String parentSpanId(String value) {
        return hexId(value, "parentSpanId", SPAN_ID_HEX_LENGTH);
    }

    static String profileId(String value) {
        return hexId(value, "profileId", PROFILE_ID_HEX_LENGTH);
    }

    private static String hexId(String value, String field, int hexLength) {
        Objects.requireNonNull(value, field);
        var len = value.length();
        if (len == 0) {
            return value;
        }
        if (len != hexLength) {
            throw new IllegalArgumentException(
                    field + " must be " + hexLength + " hex characters (or empty), got length " + len);
        }
        for (var i = 0; i < len; i++) {
            var c = value.charAt(i);
            if (!HexFormat.isHexDigit(c)) {
                throw new IllegalArgumentException(
                        field + " must be hex; invalid character '" + c + "' at index " + i);
            }
        }
        return value;
    }

    /// The wire field is an unsigned 32-bit number.
    static long flags(long flags) {
        if (flags < 0 || flags > UINT32_MAX) {
            throw new IllegalArgumentException(
                    "flags must be in the unsigned 32-bit range [0, " + UINT32_MAX + "], got " + flags);
        }
        return flags;
    }
}
