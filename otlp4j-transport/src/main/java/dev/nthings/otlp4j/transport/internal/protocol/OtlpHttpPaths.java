package dev.nthings.otlp4j.transport.internal.protocol;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/// The request path of each signal and the media type of each encoding in OTLP/HTTP.
public final class OtlpHttpPaths {

    private static final Map<SignalDescriptor<?>, String> PATHS = Map.of(
            SignalDescriptor.TRACES, "/v1/traces",
            SignalDescriptor.METRICS, "/v1/metrics",
            SignalDescriptor.LOGS, "/v1/logs",
            SignalDescriptor.PROFILES, "/v1development/profiles");

    private OtlpHttpPaths() {}

    public static String of(SignalDescriptor<?> signal) {
        return PATHS.get(signal);
    }

    public static String contentType(WireEncoding encoding) {
        return switch (encoding) {
            case PROTOBUF -> "application/x-protobuf";
            case JSON -> "application/json";
        };
    }

    /// The encoding that `mimeType`, a content type without its parameters, names, or null when OTLP/HTTP
    /// has no such encoding.
    public static @Nullable WireEncoding encoding(CharSequence mimeType) {
        var name = mimeType.toString().strip();
        for (var encoding : WireEncoding.values()) {
            if (contentType(encoding).equalsIgnoreCase(name)) {
                return encoding;
            }
        }
        return null;
    }
}
