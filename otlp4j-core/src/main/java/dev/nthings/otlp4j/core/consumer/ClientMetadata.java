package dev.nthings.otlp4j.core.consumer;

import java.security.Principal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/// The request-scoped metadata a receiver captures and carries into every consume call: the
/// authenticated principal, if any, and the selected request headers or gRPC metadata. This is what
/// makes metadata-based routing and metadata-keyed batching expressible.
///
/// Header names are case-insensitive, so they are held in lower case, and the values of names that
/// differ only in case are joined.
///
/// @param principal the authenticated principal, or empty when unauthenticated
/// @param headers   the selected request headers or gRPC metadata, keyed by lower-case name, values in order
public record ClientMetadata(Optional<Principal> principal, Map<String, List<String>> headers) {

    private static final ClientMetadata EMPTY = new ClientMetadata(Optional.empty(), Map.of());

    /// Validates and defensively copies the components.
    public ClientMetadata {
        if (principal == null) {
            throw new IllegalArgumentException("principal must be non-null; use Optional.empty()");
        }
        if (headers == null) {
            throw new IllegalArgumentException("headers must be non-null; use Map.of()");
        }
        var copied = new HashMap<String, List<String>>();
        for (var entry : headers.entrySet()) {
            if (entry.getKey() == null) {
                throw new IllegalArgumentException("header names must be non-null");
            }
            if (entry.getValue() == null) {
                throw new IllegalArgumentException("header values must be non-null");
            }
            copied.computeIfAbsent(entry.getKey().toLowerCase(Locale.ROOT), name -> new ArrayList<>())
                    .addAll(entry.getValue());
        }
        copied.replaceAll((name, values) -> List.copyOf(values));
        headers = Map.copyOf(copied);
    }

    /// The values the client sent for one header.
    ///
    /// @param name the header name, in any case
    /// @return the values in order, empty when the client did not send the header
    public List<String> header(String name) {
        return headers.getOrDefault(name.toLowerCase(Locale.ROOT), List.of());
    }

    /// The empty metadata: no principal, no headers.
    ///
    /// @return the shared empty instance
    public static ClientMetadata empty() {
        return EMPTY;
    }
}
