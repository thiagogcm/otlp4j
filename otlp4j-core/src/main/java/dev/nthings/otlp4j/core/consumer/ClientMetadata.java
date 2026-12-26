package dev.nthings.otlp4j.core.consumer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/// The headers, or gRPC metadata, a client sent with a request. Components route, partition and forward
/// by them.
///
/// Header names are case-insensitive, so they are held in lower case, and the values of names that
/// differ only in case are joined.
///
/// @param headers the headers, keyed by lower-case name, values in order
public record ClientMetadata(Map<String, List<String>> headers) {

    private static final ClientMetadata EMPTY = new ClientMetadata(Map.of());

    /// Copies the headers and normalizes their names.
    public ClientMetadata {
        headers = isNormalized(headers) ? Map.copyOf(headers) : normalized(headers);
    }

    /// Whether every name is in lower case and no list of values can change.
    private static boolean isNormalized(Map<String, List<String>> headers) {
        for (var entry : headers.entrySet()) {
            // Neither returns another object when there is nothing to do.
            if (!entry.getKey().toLowerCase(Locale.ROOT).equals(entry.getKey())
                    || List.copyOf(entry.getValue()) != entry.getValue()) {
                return false;
            }
        }
        return true;
    }

    private static Map<String, List<String>> normalized(Map<String, List<String>> headers) {
        var copied = new HashMap<String, List<String>>();
        for (var entry : headers.entrySet()) {
            copied.computeIfAbsent(entry.getKey().toLowerCase(Locale.ROOT), _ -> new ArrayList<>())
                    .addAll(entry.getValue());
        }
        copied.replaceAll((_, values) -> List.copyOf(values));
        return Map.copyOf(copied);
    }

    /// The values the client sent for one header.
    ///
    /// @param name the header name, in any case
    /// @return the values in order, empty when the client did not send the header
    public List<String> header(String name) {
        return headers.getOrDefault(name.toLowerCase(Locale.ROOT), List.of());
    }

    /// @return the metadata of a client that sent no headers
    public static ClientMetadata empty() {
        return EMPTY;
    }
}
