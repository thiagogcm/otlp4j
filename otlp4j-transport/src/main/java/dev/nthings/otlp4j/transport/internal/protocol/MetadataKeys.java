package dev.nthings.otlp4j.transport.internal.protocol;

import io.grpc.Metadata;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/// The gRPC metadata keys of text headers. Creating one checks and encodes the name, so those of the headers that most
/// calls have are created once.
public final class MetadataKeys {

    /// What OTLP clients send with a call, and the headers of common proxies, tenants and credentials.
    private static final MetadataKeys COMMON = new MetadataKeys(List.of(
            "accept-encoding", "api-key", "authorization", "baggage", "content-type", "grpc-accept-encoding",
            "grpc-encoding", "grpc-timeout", "te", "traceparent", "tracestate", "user-agent", "x-forwarded-for",
            "x-forwarded-host", "x-forwarded-proto", "x-request-id", "x-scope-orgid", "x-tenant"));

    private final Map<String, Metadata.Key<String>> keys = new HashMap<>();

    /// @param names the lower-case names of the headers to have keys for
    public MetadataKeys(Collection<String> names) {
        names.forEach(name -> keys.put(name, create(name)));
    }

    /// The keys of common headers.
    public static MetadataKeys common() {
        return COMMON;
    }

    /// The key of a header, new when it is not one of these headers nor a common one.
    ///
    /// @param name the lower-case name
    public Metadata.Key<String> of(String name) {
        var key = keys.get(name);
        if (key == null) {
            key = COMMON.keys.get(name);
        }
        return key != null ? key : create(name);
    }

    private static Metadata.Key<String> create(String name) {
        return Metadata.Key.of(name, Metadata.ASCII_STRING_MARSHALLER);
    }
}
