package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.transport.internal.server.ExportServer;
import java.time.Duration;
import java.util.concurrent.TimeoutException;

/// A running OTLP server, for an application that receives without a gateway. [OtlpReceiver#open] returns one, and
/// whoever opened it closes it. It keeps the process running until then.
public final class OtlpServer implements AutoCloseable {

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final ExportServer server;

    OtlpServer(ExportServer server) {
        this.server = server;
    }

    /// The port it listens on, which is the real one when the operating system chose it.
    public int port() {
        return server.port();
    }

    /// Stops serving and waits for the requests in flight.
    ///
    /// @throws TimeoutException when they outlast `timeout`; they are still answered, for up to 30 seconds
    public void shutdown(Duration timeout) throws InterruptedException, TimeoutException {
        server.shutdown(TimeBudget.of(timeout));
    }

    /// Shuts down within ten seconds.
    @Override
    public void close() {
        Closing.within(CLOSE_TIMEOUT, this::shutdown);
    }
}
