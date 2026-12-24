package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.transport.internal.client.ExporterSettings;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;

/// What the `OTEL_EXPORTER_OTLP_*` variables of the environment say. A setting is null when its variables are
/// unset or empty.
///
/// The variables for a single signal, such as `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, are not read, because an
/// exporter sends every signal to one endpoint.
record OtlpEnv(
        @Nullable Endpoint endpoint,
        @Nullable Tls tls,
        @Nullable OtlpProtocol protocol,
        @Nullable Compression compression,
        @Nullable Duration timeout,
        Map<String, String> headers) {

    static final String ENDPOINT = "OTEL_EXPORTER_OTLP_ENDPOINT";
    static final String HEADERS = "OTEL_EXPORTER_OTLP_HEADERS";
    static final String TIMEOUT = "OTEL_EXPORTER_OTLP_TIMEOUT";
    static final String COMPRESSION = "OTEL_EXPORTER_OTLP_COMPRESSION";
    static final String CERTIFICATE = "OTEL_EXPORTER_OTLP_CERTIFICATE";
    static final String CLIENT_CERTIFICATE = "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE";
    static final String CLIENT_KEY = "OTEL_EXPORTER_OTLP_CLIENT_KEY";
    static final String INSECURE = "OTEL_EXPORTER_OTLP_INSECURE";
    static final String PROTOCOL = "OTEL_EXPORTER_OTLP_PROTOCOL";

    /// Reads and checks every variable.
    ///
    /// @throws IllegalArgumentException when a variable is malformed
    static OtlpEnv read(UnaryOperator<String> env) {
        var endpoint = parse(env, ENDPOINT, Endpoint::parse);
        return new OtlpEnv(
                endpoint,
                tls(env, endpoint),
                parse(env, PROTOCOL, OtlpEnv::parseProtocol),
                parse(env, COMPRESSION, OtlpEnv::parseCompression),
                parse(env, TIMEOUT, OtlpEnv::parseTimeout),
                Objects.requireNonNullElse(parse(env, HEADERS, OtlpEnv::parseHeaders), Map.of()));
    }

    /// The settings of an exporter, with the defaults for what the environment does not say.
    ExporterSettings toSettings() {
        return ExporterSettings.defaults(Objects.requireNonNullElse(protocol, OtlpProtocol.GRPC)).with(draft -> {
            if (endpoint != null) {
                draft.host = endpoint.host();
                draft.port = endpoint.port();
                draft.path = endpoint.path();
            }
            if (tls != null) {
                draft.tls = tls;
            }
            if (compression != null) {
                draft.compression = compression;
            }
            if (timeout != null) {
                draft.attemptTimeout = timeout;
                draft.totalTimeout = timeout;
            }
            draft.headers = headers;
        });
    }

    private static <V> @Nullable V parse(UnaryOperator<String> env, String name, Function<String, V> parser) {
        var raw = value(env, name);
        return raw == null ? null : parser.apply(raw);
    }

    private static @Nullable String value(UnaryOperator<String> env, String name) {
        var raw = env.apply(name);
        return raw == null || raw.isEmpty() ? null : raw;
    }

    /// The scheme of the endpoint decides whether to use TLS. Without an endpoint,
    /// `OTEL_EXPORTER_OTLP_INSECURE` does, and then whether there is a certificate.
    private static @Nullable Tls tls(UnaryOperator<String> env, @Nullable Endpoint endpoint) {
        var certificates = certificates(env);
        var insecure = parse(env, INSECURE, OtlpEnv::parseInsecure);
        if (endpoint != null) {
            return endpoint.secure()
                    ? Objects.requireNonNullElse(certificates, Tls.systemTrust())
                    : Tls.disabled();
        }
        return Boolean.TRUE.equals(insecure) ? Tls.disabled() : certificates;
    }

    private static @Nullable Tls certificates(UnaryOperator<String> env) {
        var trusted = parse(env, CERTIFICATE, Path::of);
        var clientCertificate = parse(env, CLIENT_CERTIFICATE, Path::of);
        var clientKey = parse(env, CLIENT_KEY, Path::of);
        if ((clientCertificate == null) != (clientKey == null)) {
            throw new IllegalArgumentException(CLIENT_CERTIFICATE + " and " + CLIENT_KEY + " must be set together");
        }
        if (clientCertificate != null) {
            return Tls.certificate(clientCertificate, clientKey, trusted);
        }
        return trusted == null ? null : Tls.trust(trusted);
    }

    private static boolean parseInsecure(String raw) {
        return switch (raw.strip().toLowerCase(Locale.ROOT)) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException(INSECURE + " must be 'true' or 'false': " + raw);
        };
    }

    private static OtlpProtocol parseProtocol(String raw) {
        return switch (raw.strip().toLowerCase(Locale.ROOT)) {
            case "grpc" -> OtlpProtocol.GRPC;
            case "http/protobuf" -> OtlpProtocol.HTTP;
            case "http/json" -> throw new IllegalArgumentException(
                    PROTOCOL + "=http/json is not supported; the exporter sends binary protobuf only");
            default -> throw new IllegalArgumentException(
                    PROTOCOL + " must be 'grpc' or 'http/protobuf': " + raw);
        };
    }

    private static Duration parseTimeout(String raw) {
        long millis;
        try {
            millis = Long.parseLong(raw.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    TIMEOUT + " must be an integer number of milliseconds: " + raw, e);
        }
        if (millis <= 0) {
            throw new IllegalArgumentException(TIMEOUT + " must be > 0: " + raw);
        }
        return Duration.ofMillis(millis);
    }

    private static Compression parseCompression(String raw) {
        return switch (raw.strip().toLowerCase(Locale.ROOT)) {
            case "gzip" -> Compression.GZIP;
            case "none" -> Compression.NONE;
            default -> throw new IllegalArgumentException(
                    COMPRESSION + " must be 'gzip' or 'none': " + raw);
        };
    }

    /// The failures do not repeat what is malformed, because headers carry credentials.
    private static Map<String, String> parseHeaders(String raw) {
        var headers = new HashMap<String, String>();
        for (var pair : raw.split(",")) {
            var entry = pair.strip();
            if (entry.isEmpty()) {
                continue; // tolerate a trailing or doubled comma
            }
            var eq = entry.indexOf('=');
            if (eq < 0) {
                throw new IllegalArgumentException(HEADERS + " has an entry without '='");
            }
            var key = entry.substring(0, eq).strip();
            if (key.isEmpty()) {
                throw new IllegalArgumentException(HEADERS + " has an entry with an empty key");
            }
            headers.put(key, decoded(key, entry.substring(eq + 1).strip()));
        }
        return headers;
    }

    /// Decodes the `%XX` escapes of W3C baggage, where, unlike in a URL, `+` stands for itself.
    private static String decoded(String key, String value) {
        try {
            return URLDecoder.decode(value.replace("+", "%2B"), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    HEADERS + " has an invalid percent-escape in the value of '" + key + "'");
        }
    }
}
