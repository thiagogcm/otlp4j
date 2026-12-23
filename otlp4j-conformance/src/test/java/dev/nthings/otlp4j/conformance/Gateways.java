package dev.nthings.otlp4j.conformance;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayRuntime;
import dev.nthings.otlp4j.testing.TlsTestMaterial;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpReceiverFactory;
import dev.nthings.otlp4j.transport.Tls;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/// Starts the gateways of one test class. Register it as a static extension field.
///
/// Each gateway passes all four signals from an OTLP receiver, on a port of its own, to one exporter. They stop
/// together when the class finishes, because a gRPC receiver may take a second to drain an open connection. A
/// gateway that does not stop in time fails the class.
final class Gateways implements AfterAllCallback {

    /// The server's side of TLS. It trusts the client certificate of [ClientTls#CERTIFIED].
    static final Tls SERVER_TLS = Tls.custom(
            TlsTestMaterial.serverCertPem(), TlsTestMaterial.serverKeyPem(), TlsTestMaterial.caPem());

    private static final ComponentId IN = ComponentId.parse("in");
    private static final ComponentId OUT = ComponentId.parse("out");

    private final List<GatewayRuntime> running = new CopyOnWriteArrayList<>();

    /// Reads the batch of every payload and accepts it.
    static ExporterFactory.Terminal accept() {
        return (_, payload, provenance) -> {
            payload.data();
            return DeliveryResult.acceptedStage(provenance);
        };
    }

    /// Gives every payload the same result.
    static ExporterFactory.Terminal answer(Function<Provenance, DeliveryResult> result) {
        return (_, _, provenance) -> CompletableFuture.completedStage(result.apply(provenance));
    }

    /// Starts a gateway that delivers to `terminal`.
    ///
    /// @return the port of its receiver
    int start(OtlpReceiverConfig.Builder receiver, ExporterFactory.Terminal terminal) {
        return start(receiver, ExporterFactory.of("test", terminal), ComponentConfig.NONE);
    }

    /// Starts a gateway that delivers to the exporter of `factory`.
    ///
    /// @return the port of its receiver
    <C extends ComponentConfig> int start(
            OtlpReceiverConfig.Builder receiver, ExporterFactory<C> factory, C exporter) {
        var builder = Gateway.builder();
        var in = builder.receiver(IN, new OtlpReceiverFactory(), receiver.ephemeralPort().build());
        var out = builder.exporter(OUT, factory, exporter);
        for (var signal : SignalDescriptor.values()) {
            builder.pipeline(PipelineId.of(signal), path -> path.from(in).to(out));
        }
        var gateway = builder.build();
        running.add(gateway);
        gateway.start();
        return gateway.boundPort(IN).orElseThrow();
    }

    @Override
    public void afterAll(ExtensionContext context) {
        var stops = running.stream()
                .map(gateway -> CompletableFuture.runAsync(gateway::close, Thread::startVirtualThread))
                .toArray(CompletableFuture[]::new);
        CompletableFuture.allOf(stops).join();
    }
}
