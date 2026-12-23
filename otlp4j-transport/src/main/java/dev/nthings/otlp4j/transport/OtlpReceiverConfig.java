package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import java.time.Duration;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/// The configuration of an OTLP receiver. It serves one protocol on one port, and reads gzip requests without a
/// setting for it.
///
/// @param port                       the port to bind, or `0` for any free one
/// @param maxInboundMessageSizeBytes the largest request, after decompression
/// @param maxClientTimeout           the longest time a request may take, whatever the client asks for
/// @param maxInFlightRequests        the most requests served at a time, or `0` for no limit
/// @param maxInFlightBytes           the most decoded bytes of requests served at a time, or `0` for no limit
/// @param throttleRetryAfter         the wait asked of a client that is refused at those limits, or null
public record OtlpReceiverConfig(
        OtlpProtocol protocol,
        String bindHost,
        int port,
        Tls tls,
        ClientAuth clientAuth,
        int maxInboundMessageSizeBytes,
        Duration maxClientTimeout,
        int maxInFlightRequests,
        long maxInFlightBytes,
        @Nullable Duration throttleRetryAfter)
        implements ComponentConfig {

    public static final int DEFAULT_MAX_INBOUND_MESSAGE_SIZE_BYTES = 64 * 1024 * 1024;

    public static final Duration DEFAULT_MAX_CLIENT_TIMEOUT = Duration.ofSeconds(30);

    public OtlpReceiverConfig {
        Objects.requireNonNull(protocol, "protocol");
        Objects.requireNonNull(bindHost, "bindHost");
        Objects.requireNonNull(tls, "tls");
        Objects.requireNonNull(clientAuth, "clientAuth");
        Objects.requireNonNull(maxClientTimeout, "maxClientTimeout");
        Ports.requireValid(port);
        if (maxInboundMessageSizeBytes <= 0) {
            throw new IllegalArgumentException(
                    "maxInboundMessageSizeBytes must be positive: " + maxInboundMessageSizeBytes);
        }
        if (maxClientTimeout.isZero() || maxClientTimeout.isNegative()) {
            throw new IllegalArgumentException("maxClientTimeout must be positive: " + maxClientTimeout);
        }
        if (maxInFlightRequests < 0) {
            throw new IllegalArgumentException("maxInFlightRequests must be >= 0: " + maxInFlightRequests);
        }
        if (maxInFlightBytes < 0) {
            throw new IllegalArgumentException("maxInFlightBytes must be >= 0: " + maxInFlightBytes);
        }
        if (throttleRetryAfter != null && (throttleRetryAfter.isZero() || throttleRetryAfter.isNegative())) {
            throw new IllegalArgumentException("throttleRetryAfter must be positive: " + throttleRetryAfter);
        }
    }

    /// OTLP/gRPC on `localhost:4317` without TLS, requests of up to 64 MiB and 30 seconds, and no limits on those
    /// in flight.
    public static OtlpReceiverConfig defaults() {
        return builder().build();
    }

    /// A builder that starts from the [#defaults()].
    public static Builder builder() {
        return new Builder();
    }

    /// A builder that starts from this configuration.
    public Builder toBuilder() {
        var b = new Builder();
        b.protocol = protocol;
        b.bindHost = bindHost;
        b.port = port;
        b.tls = tls;
        b.clientAuth = clientAuth;
        b.maxInboundMessageSizeBytes = maxInboundMessageSizeBytes;
        b.maxClientTimeout = maxClientTimeout;
        b.maxInFlightRequests = maxInFlightRequests;
        b.maxInFlightBytes = maxInFlightBytes;
        b.throttleRetryAfter = throttleRetryAfter;
        return b;
    }

    /// This configuration on any free port, which the started receiver tells.
    public OtlpReceiverConfig withEphemeralPort() {
        return toBuilder().ephemeralPort().build();
    }

    /// Builds an [OtlpReceiverConfig].
    public static final class Builder {

        private OtlpProtocol protocol = OtlpProtocol.GRPC;
        private String bindHost = "localhost";
        private @Nullable Integer port;
        private Tls tls = Tls.disabled();
        private ClientAuth clientAuth = ClientAuth.NONE;
        private int maxInboundMessageSizeBytes = DEFAULT_MAX_INBOUND_MESSAGE_SIZE_BYTES;
        private Duration maxClientTimeout = DEFAULT_MAX_CLIENT_TIMEOUT;
        private int maxInFlightRequests = 0;
        private long maxInFlightBytes = 0L;
        private @Nullable Duration throttleRetryAfter = null;

        private Builder() {}

        /// The protocol; OTLP/gRPC when not set.
        public Builder protocol(OtlpProtocol protocol) {
            this.protocol = Objects.requireNonNull(protocol, "protocol");
            return this;
        }

        /// The address to bind; `localhost` when not set, and every interface for `0.0.0.0` or `::`.
        public Builder bindHost(String host) {
            this.bindHost = host;
            return this;
        }

        /// The port; the default port of the protocol when not set.
        public Builder port(int port) {
            this.port = port;
            return this;
        }

        public Builder endpoint(String host, int port) {
            return bindHost(host).port(port);
        }

        /// Binds any free port, which the started receiver tells.
        public Builder ephemeralPort() {
            return port(0);
        }

        public Builder tls(Tls tls) {
            this.tls = tls;
            return this;
        }

        /// What to ask of a client's certificate. Anything but [ClientAuth#NONE] needs trust material in the [Tls],
        /// without which the receiver does not start.
        public Builder clientAuth(ClientAuth clientAuth) {
            this.clientAuth = Objects.requireNonNull(clientAuth, "clientAuth");
            return this;
        }

        /// The largest request, after decompression.
        public Builder maxInboundMessageSizeBytes(int bytes) {
            this.maxInboundMessageSizeBytes = bytes;
            return this;
        }

        /// The longest time a request may take. It caps the deadline of a gRPC client. OTLP/HTTP has none, so there it
        /// bounds how long a request may take to arrive, and then how long it may take to be served.
        public Builder maxClientTimeout(Duration timeout) {
            this.maxClientTimeout = timeout;
            return this;
        }

        /// The most requests served at a time; `0`, the default, for no limit.
        public Builder maxInFlightRequests(int max) {
            this.maxInFlightRequests = max;
            return this;
        }

        /// The most decoded bytes of requests served at a time; `0`, the default, for no limit.
        public Builder maxInFlightBytes(long bytes) {
            this.maxInFlightBytes = bytes;
            return this;
        }

        /// The wait to ask of a client that is refused at those limits.
        public Builder throttleRetryAfter(Duration throttleRetryAfter) {
            this.throttleRetryAfter = throttleRetryAfter;
            return this;
        }

        public OtlpReceiverConfig build() {
            var resolvedPort = port != null ? port : protocol.defaultPort();
            return new OtlpReceiverConfig(
                    protocol, bindHost, resolvedPort, tls, clientAuth, maxInboundMessageSizeBytes,
                    maxClientTimeout, maxInFlightRequests, maxInFlightBytes, throttleRetryAfter);
        }
    }
}
