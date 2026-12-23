package dev.nthings.otlp4j.transport.internal.server;

import java.util.List;
import org.jspecify.annotations.Nullable;

/// The version of the profiles schema that a `v1development` request names in its metadata, checked before the
/// request is read. A request without one is version 1, the only version this transport speaks, so the exporter
/// sends none.
final class ProfilesDevelopmentVersion {

    /// The OTLP/HTTP header and the OTLP/gRPC metadata key.
    static final String HEADER = "otlp-profiles-development-version";

    private static final String SUPPORTED = "1";

    private ProfilesDevelopmentVersion() {}

    /// Why a request with these values of the [#HEADER] is refused, or null when it can be read.
    static @Nullable String rejection(List<String> values) {
        return values.isEmpty() || values.equals(List.of(SUPPORTED))
                ? null
                : "this server reads " + HEADER + " " + SUPPORTED + ", not " + values;
    }
}
