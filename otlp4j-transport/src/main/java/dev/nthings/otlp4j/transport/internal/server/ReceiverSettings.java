package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.transport.ClientAuth;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.Tls;
import dev.nthings.otlp4j.transport.internal.protocol.Ports;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/// What an [dev.nthings.otlp4j.transport.OtlpReceiver] is set to.
///
/// @param port                the port to bind, or `0` for any free one
/// @param maxRequestBytes     the largest request, after decompression
/// @param requestTimeout      the longest time a request may take, whatever the client asks for
/// @param maxInFlightRequests the most requests in progress at a time, or `0` for no limit
/// @param maxInFlightBytes    the most bytes of requests in progress at a time, or `0` for no limit
/// @param retryAfter          the wait asked of a client that is refused at those limits, or null
public record ReceiverSettings(
        OtlpProtocol protocol,
        String bindHost,
        int port,
        Tls tls,
        ClientAuth clientAuth,
        int maxRequestBytes,
        Duration requestTimeout,
        int maxInFlightRequests,
        long maxInFlightBytes,
        @Nullable Duration retryAfter) {

    /// @throws IllegalArgumentException for a value out of range
    public ReceiverSettings {
        // A null for one of these would show only when the receiver starts, if at all.
        Objects.requireNonNull(bindHost, "bindHost");
        Objects.requireNonNull(tls, "tls");
        Objects.requireNonNull(clientAuth, "clientAuth");
        Ports.requireValid(port);
        if (maxRequestBytes <= 0) {
            throw new IllegalArgumentException("maxRequestBytes must be positive: " + maxRequestBytes);
        }
        if (!requestTimeout.isPositive()) {
            throw new IllegalArgumentException("requestTimeout must be positive: " + requestTimeout);
        }
        if (maxInFlightRequests < 0) {
            throw new IllegalArgumentException("maxInFlightRequests must be >= 0: " + maxInFlightRequests);
        }
        if (maxInFlightBytes < 0) {
            throw new IllegalArgumentException("maxInFlightBytes must be >= 0: " + maxInFlightBytes);
        }
        if (retryAfter != null && !retryAfter.isPositive()) {
            throw new IllegalArgumentException("retryAfter must be positive: " + retryAfter);
        }
    }

    /// The part of the heap that requests in progress may add up to by default, as sent. Most take four times that
    /// size, and those with many small metric points seven, while they are decoded, changed and encoded again.
    /// Together they thus stay below a quarter of the heap even in the worst case. One that is passed on unchanged is
    /// not decoded.
    private static final int HEAP_PARTS = 30;

    /// Plaintext on the default port of `protocol`, for clients on the same host.
    public static ReceiverSettings defaults(OtlpProtocol protocol) {
        return new ReceiverSettings(
                protocol, "localhost", protocol.defaultPort(), Tls.disabled(), ClientAuth.NONE, 64 * 1024 * 1024,
                Duration.ofSeconds(30), 0, Runtime.getRuntime().maxMemory() / HEAP_PARTS, null);
    }

    /// These settings with `change` applied to them.
    public ReceiverSettings with(Consumer<Draft> change) {
        var draft = new Draft(this);
        change.accept(draft);
        return draft.toSettings();
    }

    /// Settings under change.
    public static final class Draft {

        public final OtlpProtocol protocol;
        public String bindHost;
        public int port;
        public Tls tls;
        public ClientAuth clientAuth;
        public int maxRequestBytes;
        public Duration requestTimeout;
        public int maxInFlightRequests;
        public long maxInFlightBytes;
        public @Nullable Duration retryAfter;

        private Draft(ReceiverSettings from) {
            protocol = from.protocol;
            bindHost = from.bindHost;
            port = from.port;
            tls = from.tls;
            clientAuth = from.clientAuth;
            maxRequestBytes = from.maxRequestBytes;
            requestTimeout = from.requestTimeout;
            maxInFlightRequests = from.maxInFlightRequests;
            maxInFlightBytes = from.maxInFlightBytes;
            retryAfter = from.retryAfter;
        }

        private ReceiverSettings toSettings() {
            return new ReceiverSettings(
                    protocol, bindHost, port, tls, clientAuth, maxRequestBytes, requestTimeout, maxInFlightRequests,
                    maxInFlightBytes, retryAfter);
        }
    }
}
