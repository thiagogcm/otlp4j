package dev.nthings.otlp4j.transport.internal.client;

import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/// Checks the headers of export requests, before they are sent. What passes can be sent over both protocols: a
/// name of `[0-9a-zA-Z_.-]` that does not end in `-bin`, which gRPC reserves, and a value of printable ASCII and
/// tabs, which leaves no room for header injection.
///
/// A failure names the header and never its value, which may be a credential.
public final class Headers {

    /// Request headers that describe the message or the connection they arrived with.
    private static final Set<String> MESSAGE_HEADERS = Set.of(
            "accept-encoding", "connection", "content-encoding", "content-length", "content-type", "expect", "host",
            "keep-alive", "proxy-connection", "te", "trailer", "transfer-encoding", "upgrade");

    private Headers() {}

    private static void requireValidName(String name) {
        Objects.requireNonNull(name, "header name");
        if (name.isEmpty()) {
            throw new IllegalArgumentException("header name must not be empty");
        }
        for (var i = 0; i < name.length(); i++) {
            var c = name.charAt(i);
            var valid = (c >= '0' && c <= '9')
                    || (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || c == '_' || c == '.' || c == '-';
            if (!valid) {
                throw new IllegalArgumentException(
                        "header name '" + name + "' contains an invalid character at index " + i);
            }
        }
        if (name.regionMatches(true, name.length() - 4, "-bin", 0, 4)) {
            throw new IllegalArgumentException(
                    "header name '" + name + "' uses the gRPC-reserved -bin suffix");
        }
    }

    /// Checks the name of a client header to forward. A header that describes the received message or its
    /// connection, such as `content-encoding` or `grpc-timeout`, is not true of the exported request and would
    /// corrupt it.
    public static void requireForwardable(String name) {
        requireValidName(name);
        var normalized = name.toLowerCase(Locale.ROOT);
        if (MESSAGE_HEADERS.contains(normalized) || normalized.startsWith("grpc-")) {
            throw new IllegalArgumentException(
                    "header '" + name + "' describes the received message and cannot be forwarded");
        }
    }

    public static void requireValidValue(String name, String value) {
        Objects.requireNonNull(value, () -> "header '" + name + "' has a null value");
        for (var i = 0; i < value.length(); i++) {
            var c = value.charAt(i);
            var valid = c == '\t' || (c >= 0x20 && c <= 0x7E);
            if (!valid) {
                throw new IllegalArgumentException(
                        "header '" + name + "' value contains an invalid character at index " + i);
            }
        }
    }

    /// Checks every header and returns them.
    public static Map<String, String> requireValid(Map<String, String> headers) {
        Objects.requireNonNull(headers, "headers");
        for (var entry : headers.entrySet()) {
            requireValidName(entry.getKey());
            requireValidValue(entry.getKey(), entry.getValue());
        }
        return headers;
    }
}
