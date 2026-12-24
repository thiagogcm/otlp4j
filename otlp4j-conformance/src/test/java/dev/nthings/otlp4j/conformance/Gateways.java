package dev.nthings.otlp4j.conformance;

import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.testing.TlsTestMaterial;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import dev.nthings.otlp4j.transport.Tls;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/// Starts the gateways of one test class. Register it as a static extension field.
///
/// Each gateway passes all four signals from an OTLP receiver, on a port of its own, to one exporter. They stop
/// together when the class finishes, because a gRPC receiver may take a second to drain an open connection. A
/// gateway that does not stop in time fails the class.
final class Gateways implements AfterAllCallback {

    /// The server's side of TLS. It trusts the client certificate of [ClientTls#CERTIFIED].
    static final Tls SERVER_TLS = Tls.certificate(
            TlsTestMaterial.serverCertPem(), TlsTestMaterial.serverKeyPem(), TlsTestMaterial.caPem());

    private final List<Gateway> running = new CopyOnWriteArrayList<>();

    /// Reads the batch of every payload and accepts it.
    static ExporterFactory.Terminal accept() {
        return (_, payload) -> {
            payload.data();
            return DeliveryResult.accepted();
        };
    }

    /// Gives every payload the same result.
    static ExporterFactory.Terminal answer(DeliveryResult result) {
        return (_, _) -> result;
    }

    /// Starts a gateway that delivers to `terminal`.
    ///
    /// @return the port of its receiver
    int start(OtlpReceiver receiver, ExporterFactory.Terminal terminal) {
        return start(receiver, ExporterFactory.ofConsumer("test", terminal));
    }

    /// Starts a gateway that delivers to `exporter`.
    ///
    /// @return the port of its receiver
    int start(OtlpReceiver receiver, ExporterFactory exporter) {
        var builder = Gateway.builder();
        var in = builder.receiver(receiver.withAnyPort());
        var out = builder.exporter(exporter);
        for (var signal : Signal.values()) {
            builder.pipeline(signal).from(in).to(out);
        }
        var gateway = builder.start();
        running.add(gateway);
        return gateway.port(in);
    }

    @Override
    public void afterAll(ExtensionContext context) {
        var stops = running.stream()
                .map(gateway -> CompletableFuture.runAsync(gateway::close, Thread::startVirtualThread))
                .toArray(CompletableFuture[]::new);
        CompletableFuture.allOf(stops).join();
    }
}
