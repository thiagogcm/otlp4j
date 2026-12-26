package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.Tls;
import dev.nthings.otlp4j.transport.internal.protocol.Ports;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.zip.Deflater;
import org.jspecify.annotations.Nullable;

/// What an [dev.nthings.otlp4j.transport.OtlpExporter] is set to.
///
/// @param path             the prefix of the OTLP/HTTP request paths, such as `/otlp`; gRPC ignores it
/// @param headers          the headers sent with every request, by lower-case name
/// @param headerSupplier   called on every export for headers that win over `headers`, or null
/// @param forwardedHeaders the lower-case names of the client's headers that are passed on
/// @param compressionLevel from 1 for the fastest gzip to 9 for the smallest
/// @param attemptTimeout   the time one attempt may take
/// @param totalTimeout     the time an export may take with its retries
/// @param maxRequestBytes  the largest request, before and after compression
/// @param maxResponseBytes the largest response, after decompression
/// @param queue            the queue of each signal in a gateway, or null for none
public record ExporterSettings(
        OtlpProtocol protocol,
        String host,
        int port,
        String path,
        Tls tls,
        Map<String, String> headers,
        @Nullable Supplier<Map<String, String>> headerSupplier,
        Set<String> forwardedHeaders,
        Compression compression,
        int compressionLevel,
        Duration attemptTimeout,
        Duration totalTimeout,
        RetryPolicy retry,
        long maxRequestBytes,
        long maxResponseBytes,
        @Nullable QueuePolicy queue) {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);

    /// @throws IllegalArgumentException when a header cannot be sent over both protocols, and for a value out of range
    public ExporterSettings {
        Objects.requireNonNull(protocol, "protocol");
        Objects.requireNonNull(host, "host");
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(tls, "tls");
        Objects.requireNonNull(compression, "compression");
        Objects.requireNonNull(retry, "retry");
        headers = Headers.requireValid(headers).entrySet().stream().collect(Collectors.toUnmodifiableMap(
                header -> lowerCase(header.getKey()), Map.Entry::getValue, (_, last) -> last));
        forwardedHeaders.forEach(Headers::requireForwardable);
        forwardedHeaders = forwardedHeaders.stream()
                .map(ExporterSettings::lowerCase)
                .collect(Collectors.toUnmodifiableSet());
        path = withoutTrailingSlash(path);
        Ports.requireValid(port);
        if (compressionLevel < Deflater.BEST_SPEED || compressionLevel > Deflater.BEST_COMPRESSION) {
            throw new IllegalArgumentException("the compression level must be from 1 to 9: " + compressionLevel);
        }
        if (!attemptTimeout.isPositive()) {
            throw new IllegalArgumentException("the timeout must be positive: " + attemptTimeout);
        }
        if (totalTimeout.compareTo(attemptTimeout) < 0) {
            throw new IllegalArgumentException("the total timeout must be at least that of one attempt: "
                    + totalTimeout + " < " + attemptTimeout);
        }
        requireArraySize("maxRequestBytes", maxRequestBytes);
        requireArraySize("maxResponseBytes", maxResponseBytes);
    }

    /// Plaintext to the default port of `protocol` on localhost.
    public static ExporterSettings defaults(OtlpProtocol protocol) {
        return new ExporterSettings(
                protocol, "localhost", protocol.defaultPort(), "", Tls.disabled(), Map.of(), null, Set.of(),
                Compression.NONE, Deflater.BEST_SPEED, DEFAULT_TIMEOUT, DEFAULT_TIMEOUT, RetryPolicy.defaults(),
                64L * 1024 * 1024, 4L * 1024 * 1024, QueuePolicy.defaults());
    }

    /// These settings with `change` applied to them.
    public ExporterSettings with(Consumer<Draft> change) {
        var draft = new Draft(this);
        change.accept(draft);
        return draft.toSettings();
    }

    /// The destination as a URL, without anything that could be secret.
    public String endpoint() {
        var authority = (host.contains(":") ? "[" + host + "]" : host) + ":" + port;
        return (tls instanceof Tls.Disabled ? "http://" : "https://") + authority + path;
    }

    public static String lowerCase(String headerName) {
        return headerName.toLowerCase(Locale.ROOT);
    }

    /// The prefix with a slash before it and none after it, or an empty string for no prefix.
    private static String withoutTrailingSlash(String path) {
        var prefix = path.strip().replaceAll("/+$", "");
        return prefix.isEmpty() || prefix.startsWith("/") ? prefix : "/" + prefix;
    }

    /// A message is one byte array, so a larger limit could not be honoured.
    private static void requireArraySize(String name, long bytes) {
        if (bytes <= 0 || bytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    name + " must be positive and at most " + Integer.MAX_VALUE + ": " + bytes);
        }
    }

    /// Settings under change.
    public static final class Draft {

        public OtlpProtocol protocol;
        public String host;
        public int port;
        public String path;
        public Tls tls;
        public Map<String, String> headers;
        public @Nullable Supplier<Map<String, String>> headerSupplier;
        public Set<String> forwardedHeaders;
        public Compression compression;
        public int compressionLevel;
        public Duration attemptTimeout;
        public Duration totalTimeout;
        public RetryPolicy retry;
        public long maxRequestBytes;
        public long maxResponseBytes;
        public @Nullable QueuePolicy queue;

        private Draft(ExporterSettings from) {
            protocol = from.protocol;
            host = from.host;
            port = from.port;
            path = from.path;
            tls = from.tls;
            headers = from.headers;
            headerSupplier = from.headerSupplier;
            forwardedHeaders = from.forwardedHeaders;
            compression = from.compression;
            compressionLevel = from.compressionLevel;
            attemptTimeout = from.attemptTimeout;
            totalTimeout = from.totalTimeout;
            retry = from.retry;
            maxRequestBytes = from.maxRequestBytes;
            maxResponseBytes = from.maxResponseBytes;
            queue = from.queue;
        }

        private ExporterSettings toSettings() {
            return new ExporterSettings(
                    protocol, host, port, path, tls, headers, headerSupplier, forwardedHeaders, compression,
                    compressionLevel, attemptTimeout, totalTimeout, retry, maxRequestBytes, maxResponseBytes, queue);
        }
    }
}
