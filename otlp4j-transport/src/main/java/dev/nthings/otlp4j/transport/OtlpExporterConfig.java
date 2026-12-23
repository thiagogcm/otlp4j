package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.policy.TimeoutPolicy;
import dev.nthings.otlp4j.transport.internal.client.Headers;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/// The configuration of an OTLP exporter.
///
/// `retry` and `timeout` bound one export, retries included. `queue` and `redelivery` apply only in a
/// gateway: each signal gets a queue of its own, which acknowledges a payload once it holds it, merges what
/// waits there into larger requests, and exports each request again under `redelivery` when an export has
/// failed retryably. A full queue refuses the payload, so its sender keeps it. Without a queue the sender
/// waits for the export and is told how it ended.
///
/// @param path             the prefix of the OTLP/HTTP request paths, such as `/otlp`; gRPC ignores it
/// @param headers          the headers sent with every request, by lower-case name
/// @param headerSupplier   called on every export for headers that win over `headers`, or null
/// @param forwardedHeaders the names of the headers of the telemetry's sender that are passed on to the
///                         destination, winning over both. The queue keeps telemetry with different values
///                         of them in separate requests
/// @param maxRequestBytes  the largest request, before and after compression
/// @param maxResponseBytes the largest response, after decompression
/// @param queue            the queue of each signal in a gateway, or null for none
public record OtlpExporterConfig(
        OtlpProtocol protocol,
        String host,
        int port,
        String path,
        Tls tls,
        Map<String, String> headers,
        Compression compression,
        RetryPolicy retry,
        TimeoutPolicy timeout,
        @Nullable Supplier<Map<String, String>> headerSupplier,
        Set<String> forwardedHeaders,
        long maxRequestBytes,
        long maxResponseBytes,
        @Nullable DeliveryQueuePolicy queue,
        RedeliveryPolicy redelivery)
        implements ComponentConfig {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);

    /// @throws IllegalArgumentException when a header cannot be sent over both protocols, and for a port or
    ///                                  size out of range
    public OtlpExporterConfig {
        Objects.requireNonNull(protocol, "protocol");
        Objects.requireNonNull(host, "host");
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(tls, "tls");
        Objects.requireNonNull(compression, "compression");
        Objects.requireNonNull(retry, "retry");
        Objects.requireNonNull(timeout, "timeout");
        Objects.requireNonNull(redelivery, "redelivery");
        headers = Headers.requireValid(headers).entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(
                        header -> lowerCase(header.getKey()), Map.Entry::getValue, (_, last) -> last));
        forwardedHeaders.forEach(Headers::requireForwardable);
        forwardedHeaders = forwardedHeaders.stream()
                .map(OtlpExporterConfig::lowerCase)
                .collect(Collectors.toUnmodifiableSet());
        path = withoutTrailingSlash(path);
        Ports.requireValid(port);
        requireArraySize("maxRequestBytes", maxRequestBytes);
        requireArraySize("maxResponseBytes", maxResponseBytes);
    }

    /// OTLP/gRPC to `localhost:4317` without TLS or compression, ten seconds for an export, and the default
    /// retry, queue and redelivery.
    public static OtlpExporterConfig defaults() {
        return builder().build();
    }

    /// A builder that starts from the [#defaults()].
    public static Builder builder() {
        return new Builder();
    }

    /// A builder that starts from this configuration. All of it counts as set, so
    /// [Builder#fromEnvironment()] adds only headers that are missing here.
    public Builder toBuilder() {
        var b = new Builder();
        b.protocol = protocol;
        b.port = port;
        b.host = host;
        b.path = path;
        b.tls = tls;
        b.headers.putAll(headers);
        b.compression = compression;
        b.retry = retry;
        b.perAttempt = timeout.perAttempt();
        b.totalTimeout = timeout.total();
        b.headerSupplier = headerSupplier;
        b.forwardedHeaders = forwardedHeaders;
        b.maxRequestBytes = maxRequestBytes;
        b.maxResponseBytes = maxResponseBytes;
        b.queue = queue;
        b.redelivery = redelivery;
        return b;
    }

    private static String lowerCase(String headerName) {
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

    /// Builds an [OtlpExporterConfig].
    public static final class Builder {

        // Null for what the caller has not set, which the environment may then decide.
        private @Nullable OtlpProtocol protocol;
        private @Nullable String host;
        private @Nullable Integer port;
        private @Nullable String path;
        private @Nullable Tls tls;
        private @Nullable Compression compression;
        private @Nullable Duration perAttempt;
        private @Nullable Duration totalTimeout;
        private final Map<String, String> headers = new HashMap<>();
        private RetryPolicy retry = RetryPolicy.defaults();
        private @Nullable Supplier<Map<String, String>> headerSupplier;
        private Set<String> forwardedHeaders = Set.of();
        private long maxRequestBytes = 64L * 1024 * 1024;
        private long maxResponseBytes = 4L * 1024 * 1024;
        private @Nullable DeliveryQueuePolicy queue = DeliveryQueuePolicy.defaults();
        private RedeliveryPolicy redelivery = RedeliveryPolicy.defaults();
        private @Nullable UnaryOperator<String> env;

        private Builder() {}

        /// The protocol; OTLP/gRPC when not set.
        public Builder protocol(OtlpProtocol protocol) {
            this.protocol = Objects.requireNonNull(protocol, "protocol");
            return this;
        }

        /// Sets host, port, path and TLS from a `scheme://host[:port][/prefix]` URL. `https` trusts the
        /// certificates the JVM trusts; call [#tls] afterwards for others. A URL without a port means 80 or
        /// 443, by its scheme, and not the default port of OTLP.
        public Builder endpoint(String url) {
            var endpoint = Endpoint.parse(url);
            this.host = endpoint.host();
            this.port = endpoint.port();
            this.path = endpoint.path();
            this.tls = endpoint.secure() ? Tls.systemTrust() : Tls.disabled();
            return this;
        }

        public Builder endpoint(String host, int port) {
            return host(host).port(port);
        }

        /// The host; `localhost` when not set.
        public Builder host(String host) {
            this.host = Objects.requireNonNull(host, "host");
            return this;
        }

        /// The port; the default port of the protocol when not set.
        public Builder port(int port) {
            this.port = port;
            return this;
        }

        /// The prefix of the OTLP/HTTP request paths, such as `/otlp`. gRPC ignores it.
        public Builder path(String path) {
            this.path = Objects.requireNonNull(path, "path");
            return this;
        }

        /// The time one attempt may take, and the whole export too unless [#totalTimeout] says otherwise.
        public Builder timeout(Duration timeout) {
            this.perAttempt = Objects.requireNonNull(timeout, "timeout");
            return this;
        }

        /// The time an export may take with its retries, at least that of one attempt.
        public Builder totalTimeout(Duration totalTimeout) {
            this.totalTimeout = Objects.requireNonNull(totalTimeout, "totalTimeout");
            return this;
        }

        public Builder timeoutPolicy(TimeoutPolicy timeout) {
            return timeout(timeout.perAttempt()).totalTimeout(timeout.total());
        }

        public Builder tls(Tls tls) {
            this.tls = Objects.requireNonNull(tls, "tls");
            return this;
        }

        /// Adds a header to every request, in place of one with the same name.
        public Builder addHeader(String name, String value) {
            this.headers.put(lowerCase(name), value);
            return this;
        }

        /// Sets the headers of every request, in place of those added before.
        public Builder headers(Map<String, String> headers) {
            this.headers.clear();
            headers.forEach(this::addHeader);
            return this;
        }

        /// Sets a source of headers that change, such as a token that expires. Every export calls it, and
        /// concurrent exports do so concurrently. Its headers win over the ones set here, and an invalid
        /// one fails the export for good.
        public Builder headers(Supplier<Map<String, String>> headerSupplier) {
            this.headerSupplier = Objects.requireNonNull(headerSupplier, "headerSupplier");
            return this;
        }

        /// Passes the named headers of the telemetry's sender, such as a tenant id, on to the destination
        /// with every value they have. They win over the other headers, whose value the destination gets
        /// when the sender did not send one. Replaces the names set before.
        ///
        /// Name a header that carries credentials, such as `authorization`, only for a destination that may
        /// hold them.
        public Builder forwardHeaders(String... names) {
            this.forwardedHeaders = Set.copyOf(List.of(names));
            return this;
        }

        public Builder compression(Compression compression) {
            this.compression = Objects.requireNonNull(compression, "compression");
            return this;
        }

        public Builder retryPolicy(RetryPolicy retry) {
            this.retry = Objects.requireNonNull(retry, "retry");
            return this;
        }

        /// The queue of each signal in a gateway. A standalone [OtlpExporter] has none.
        public Builder queue(DeliveryQueuePolicy queue) {
            this.queue = Objects.requireNonNull(queue, "queue");
            return this;
        }

        /// Has a gateway export without a queue, so that a sender waits for the export and is told of its
        /// failure. Nothing is then redelivered.
        public Builder noQueue() {
            this.queue = null;
            return this;
        }

        /// How the queue repeats exports that failed retryably.
        public Builder redelivery(RedeliveryPolicy redelivery) {
            this.redelivery = Objects.requireNonNull(redelivery, "redelivery");
            return this;
        }

        /// The largest request, before and after compression.
        public Builder maxRequestBytes(long bytes) {
            this.maxRequestBytes = bytes;
            return this;
        }

        /// The largest response, after decompression.
        public Builder maxResponseBytes(long bytes) {
            this.maxResponseBytes = bytes;
            return this;
        }

        /// Takes what is not set here from the `OTEL_EXPORTER_OTLP_*` environment variables: endpoint,
        /// protocol, headers, timeout, compression, and TLS. What is set here wins, whether before or after
        /// this call, and header by header. [#build()] fails for a malformed variable.
        public Builder fromEnvironment() {
            return fromEnvironment(System::getenv);
        }

        Builder fromEnvironment(UnaryOperator<String> env) {
            this.env = env;
            return this;
        }

        public OtlpExporterConfig build() {
            var fromEnv = env == null ? OtlpEnv.EMPTY : OtlpEnv.read(env);
            var endpoint = fromEnv.endpoint();
            var protocol = firstSet(this.protocol, fromEnv.protocol(), OtlpProtocol.GRPC);
            var attempt = firstSet(perAttempt, fromEnv.timeout(), DEFAULT_TIMEOUT);
            var headers = new HashMap<String, String>();
            fromEnv.headers().forEach((name, value) -> headers.put(lowerCase(name), value));
            headers.putAll(this.headers);
            return new OtlpExporterConfig(
                    protocol,
                    firstSet(host, endpoint == null ? null : endpoint.host(), "localhost"),
                    firstSet(port, endpoint == null ? null : endpoint.port(), protocol.defaultPort()),
                    firstSet(path, endpoint == null ? null : endpoint.path(), ""),
                    firstSet(tls, fromEnv.tls(), Tls.disabled()),
                    headers,
                    firstSet(compression, fromEnv.compression(), Compression.NONE),
                    retry,
                    new TimeoutPolicy(attempt, Objects.requireNonNullElse(totalTimeout, attempt)),
                    headerSupplier,
                    forwardedHeaders,
                    maxRequestBytes,
                    maxResponseBytes,
                    queue,
                    redelivery);
        }

        private static <V> V firstSet(@Nullable V caller, @Nullable V environment, V otherwise) {
            return caller != null ? caller : Objects.requireNonNullElse(environment, otherwise);
        }
    }
}
