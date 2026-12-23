package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class ExportHeaders {

    private ExportHeaders() {}

    /// The headers of one export by lower-case name. Of the sources that name the same header, the last wins: the
    /// headers of the configuration, its supplier, the forwarded headers of `client`, and `trace`.
    ///
    /// @param trace the headers that carry the trace of the export
    /// @throws IllegalArgumentException when a supplied or forwarded header cannot be sent
    static Map<String, List<String>> resolve(
            OtlpExporterConfig config, ClientMetadata client, Map<String, String> trace) {
        var resolved = new HashMap<String, List<String>>();
        config.headers().forEach((name, value) -> resolved.put(name, List.of(value)));
        var supplier = config.headerSupplier();
        if (supplier != null) {
            Headers.requireValid(supplier.get())
                    .forEach((name, value) -> resolved.put(name.toLowerCase(Locale.ROOT), List.of(value)));
        }
        resolved.putAll(forwarded(config.forwardedHeaders(), client));
        if (trace.containsKey("traceparent")) {
            // The state belongs to the trace it came with, and the new one may have none to replace it.
            resolved.remove("tracestate");
        }
        trace.forEach((name, value) -> resolved.put(name, List.of(value)));
        return resolved;
    }

    /// The headers among `names` that the client sent, with every value it sent for them.
    ///
    /// @param names the lower-case names of the headers to forward
    /// @throws IllegalArgumentException when a value cannot be sent over both protocols
    public static Map<String, List<String>> forwarded(Set<String> names, ClientMetadata client) {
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
