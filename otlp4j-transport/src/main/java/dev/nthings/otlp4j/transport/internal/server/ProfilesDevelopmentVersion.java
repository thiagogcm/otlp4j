package dev.nthings.otlp4j.transport.internal.server;

import java.util.List;
import org.jspecify.annotations.Nullable;

/// The receiving side of the OTLP Profiles development version: request metadata that names the schema
/// of a `v1development` request, so that a server can refuse one it cannot read before deserializing
/// it. A request without the metadata is version 1, the only version this transport speaks, which is
/// also why the exporter does not send it.
final class ProfilesDevelopmentVersion {

    /// The OTLP/HTTP header and the OTLP/gRPC metadata key.
    static final String HEADER = "otlp-profiles-development-version";

    private static final String SUPPORTED = "1";

    private ProfilesDevelopmentVersion() {}

    /// Why a request carrying `values` must be refused, or `null` when it may be read. Every refusal
    /// answers alike, so a malformed value, a repeated one, and an unsupported version need no telling
    /// apart.
    ///
    /// @param values every value of the metadata on the request, empty when it is absent
    /// @return the refusal message, or `null` to accept the request
    static @Nullable String rejection(List<String> values) {
        return values.isEmpty() || values.equals(List.of(SUPPORTED))
                ? null
                : "this server reads " + HEADER + " " + SUPPORTED + ", not " + values;
    }
}
