package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Set;

/// A listening socket that serves the export endpoints over one OTLP protocol.
interface WireServer {

    Set<String> WILDCARD_HOSTS = Set.of("", "0.0.0.0", "::", "0:0:0:0:0:0:0:0");

    /// Binds the port and starts serving.
    ///
    /// @throws IOException when the port cannot be bound
    void start() throws IOException;

    /// The bound port.
    int port();

    /// Stops accepting work, waits for the requests in flight, and aborts what is left after `limit`.
    /// Blocks until the port and the connections are closed.
    void stop(Duration limit) throws InterruptedException;

    /// The address `config` binds. The wildcard hosts bind every interface, any other host its own.
    static InetSocketAddress bindAddress(OtlpReceiverConfig config) {
        return WILDCARD_HOSTS.contains(config.bindHost())
                ? new InetSocketAddress(config.port())
                : new InetSocketAddress(config.bindHost(), config.port());
    }
}
