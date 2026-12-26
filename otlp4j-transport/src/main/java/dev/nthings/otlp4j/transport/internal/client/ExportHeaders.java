package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

public final class ExportHeaders {

    /// The supplier of the configuration failed, or supplied a header that cannot be sent. The next call may not.
    static final class SupplierException extends RuntimeException {

        private SupplierException(RuntimeException cause) {
            super(cause);
        }
    }

    private ExportHeaders() {}

    /// The headers of one export by lower-case name. Of the sources that name the same header, the last wins: the
    /// headers of the configuration, its supplier, the forwarded headers of `client`, and `trace`.
    ///
    /// @param trace the headers that carry the trace of the export
    /// @throws SupplierException        when the supplier does not give headers that can be sent
    /// @throws IllegalArgumentException when a forwarded header cannot be sent
    static Map<String, List<String>> resolve(
            ExporterSettings settings, ClientMetadata client, Map<String, String> trace) {
        var supplier = settings.headerSupplier();
        if (supplier == null && settings.headers().isEmpty() && settings.forwardedHeaders().isEmpty()
                && trace.isEmpty()) {
            return Map.of();
        }
        var resolved = new HashMap<String, List<String>>();
        settings.headers().forEach((name, value) -> resolved.put(name, List.of(value)));
        if (supplier != null) {
            supplied(supplier).forEach((name, value) -> resolved.put(name.toLowerCase(Locale.ROOT), List.of(value)));
        }
        resolved.putAll(forwarded(settings.forwardedHeaders(), client));
        if (trace.containsKey("traceparent")) {
            // The state belongs to the trace it came with, and the new one may have none to replace it.
            resolved.remove("tracestate");
        }
        trace.forEach((name, value) -> resolved.put(name, List.of(value)));
        return resolved;
    }

    private static Map<String, String> supplied(Supplier<Map<String, String>> supplier) {
        try {
            return Headers.requireValid(supplier.get());
        } catch (RuntimeException failure) {
            throw new SupplierException(failure);
        }
    }

    /// The headers among `names` that the client sent, with every value it sent for them.
    ///
    /// @param names the lower-case names of the headers to forward
    /// @throws IllegalArgumentException when a value cannot be sent over both protocols
    public static Map<String, List<String>> forwarded(Set<String> names, ClientMetadata client) {
        if (names.isEmpty() || client.headers().isEmpty()) {
            return Map.of();
        }
        var forwarded = new HashMap<String, List<String>>();
        for (var name : names) {
            var values = client.header(name);
            if (!values.isEmpty()) {
                values.forEach(value -> Headers.requireValidValue(name, value));
                forwarded.put(name, values);
            }
        }
        return forwarded;
    }
}
