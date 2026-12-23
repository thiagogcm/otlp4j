package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.service.GatewayRuntime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/// Releases what the wire tests of one class start. Register it as a static extension field.
///
/// A client or exporter is closed after the test that created it. Receivers and graph runtimes are
/// stopped together when the class finishes, because a gRPC receiver may take a second to drain an open
/// connection: stopping together costs that once per class instead of once per test. Each test still gets
/// its own receiver on its own ephemeral port, and a test that asserts on a shutdown performs it itself.
final class WireCleanup implements AfterEachCallback, AfterAllCallback {

    private final List<AutoCloseable> clients = new CopyOnWriteArrayList<>();
    private final List<AutoCloseable> servers = new CopyOnWriteArrayList<>();

    /// Closes `client` after the current test.
    <T extends AutoCloseable> T client(T client) {
        clients.add(client);
        return client;
    }

    /// Stops `receiver` when the test class finishes.
    OtlpReceiver receiver(OtlpReceiver receiver) {
        servers.add(receiver);
        return receiver;
    }

    /// Stops `runtime` when the test class finishes.
    GatewayRuntime runtime(GatewayRuntime runtime) {
        servers.add(runtime);
        return runtime;
    }

    @Override
    public void afterEach(ExtensionContext context) {
        for (var client : clients) {
            try {
                client.close();
            } catch (Exception ignored) {
                // keep tearing down
            }
        }
        clients.clear();
    }

    @Override
    public void afterAll(ExtensionContext context) {
        var stops = servers.stream().map(server -> Background.run(server::close)).toList();
        servers.clear();
        // How a stop ended is not for the cleanup to judge.
        stops.forEach(stop -> stop.exceptionally(_ -> null).join());
    }
}
