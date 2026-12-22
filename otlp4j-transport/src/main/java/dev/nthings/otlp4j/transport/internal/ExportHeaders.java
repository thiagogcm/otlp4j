package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.transport.Headers;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/// The headers of one export request, for both protocols.
public final class ExportHeaders {

    private ExportHeaders() {}

    /// Resolves the headers of one export from its three sources. For a name in several, the per-export
    /// supplier wins over the static headers, and a forwarded client header wins over both: a configured
    /// value is what the destination gets when the client did not send the header.
    ///
    /// The static headers were validated when the config was built. The other two change per export, so
    /// they are validated here, and an invalid one fails the export, which is not retried.
    ///
    /// @param config the exporter config
    /// @param client the metadata of the client whose telemetry is exported
    /// @return the header values by lower-case name
    public static Map<String, List<String>> resolve(OtlpExporterConfig config, ClientMetadata client) {
        var resolved = new HashMap<String, List<String>>();
        config.headers().forEach((name, value) -> resolved.put(name, List.of(value)));
        var supplier = config.headerSupplier();
        if (supplier != null) {
            Headers.requireValid(supplier.get())
                    .forEach((name, value) -> resolved.put(name.toLowerCase(Locale.ROOT), List.of(value)));
        }
        resolved.putAll(forwarded(config.forwardedHeaders(), client));
        return resolved;
    }

    /// The headers among `names` that the client sent, with every value it sent for them.
    ///
    /// @param names  the lower-case names of the headers to forward
    /// @param client the metadata of the client whose telemetry is exported
    /// @return the header values by name
    /// @throws IllegalArgumentException when a value cannot be sent unchanged over both protocols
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
