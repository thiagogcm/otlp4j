package dev.nthings.otlp4j.transport.internal;

import java.io.IOException;
import java.time.Duration;

/// A listening socket that serves the export endpoints over one OTLP protocol.
interface WireServer {

    /// Binds the port and starts serving.
    ///
    /// @throws IOException when the port cannot be bound
    void start() throws IOException;

    /// The bound port.
    int port();

    /// Stops accepting work, waits for the requests in flight, and aborts what is left after `limit`.
    /// Blocks until the port and the connections are closed.
    void stop(Duration limit) throws InterruptedException;
}
