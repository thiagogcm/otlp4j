package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Map;

/// The media type of OTLP/HTTP with binary protobuf and the request path of each signal.
final class OtlpHttpPaths {

    static final String CONTENT_TYPE = "application/x-protobuf";

    private static final Map<SignalDescriptor<?>, String> PATHS = Map.of(
            SignalDescriptor.TRACES, "/v1/traces",
            SignalDescriptor.METRICS, "/v1/metrics",
            SignalDescriptor.LOGS, "/v1/logs",
            SignalDescriptor.PROFILES, "/v1development/profiles");

    private OtlpHttpPaths() {}

    static String of(SignalDescriptor<?> signal) {
        return PATHS.get(signal);
    }

    /// Whether `mimeType`, a content type without its parameters, is binary protobuf.
    static boolean isProtobuf(CharSequence mimeType) {
        return CONTENT_TYPE.equalsIgnoreCase(mimeType.toString().strip());
    }
}
