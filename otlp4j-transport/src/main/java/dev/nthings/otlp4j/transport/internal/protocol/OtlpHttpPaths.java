package dev.nthings.otlp4j.transport.internal.protocol;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.signal.Signal;
import io.netty.util.AsciiString;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/// The request path of each signal and the media type of each encoding in OTLP/HTTP.
public final class OtlpHttpPaths {

    private static final Map<Signal<?>, String> PATHS = Map.of(
            Signal.TRACES, "/v1/traces",
            Signal.METRICS, "/v1/metrics",
            Signal.LOGS, "/v1/logs",
            Signal.PROFILES, "/v1development/profiles");

    private static final AsciiString PROTOBUF = AsciiString.cached("application/x-protobuf");
    private static final AsciiString JSON = AsciiString.cached("application/json");
    private static final WireEncoding[] ENCODINGS = WireEncoding.values();

    private OtlpHttpPaths() {}

    public static String of(Signal<?> signal) {
        return PATHS.get(signal);
    }

    public static AsciiString contentType(WireEncoding encoding) {
        return switch (encoding) {
            case PROTOBUF -> PROTOBUF;
            case JSON -> JSON;
        };
    }

    /// The encoding that `mimeType`, a content type without its parameters, names, or null when OTLP/HTTP
    /// has no such encoding.
    public static @Nullable WireEncoding encoding(CharSequence mimeType) {
        var name = AsciiString.trim(mimeType);
        for (var encoding : ENCODINGS) {
            if (contentType(encoding).contentEqualsIgnoreCase(name)) {
                return encoding;
            }
        }
        return null;
    }
}
