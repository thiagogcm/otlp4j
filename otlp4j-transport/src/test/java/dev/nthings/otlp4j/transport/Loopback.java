package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.policy.RetryPolicy;
import java.time.Duration;

/// Exporters and receivers that talk to each other on this host.
final class Loopback {

    private Loopback() {}

    /// An exporter that attempts each export once.
    static OtlpExporter exporter(OtlpProtocol protocol, int port) {
        return OtlpExporter.of(protocol)
                .withEndpoint("http://localhost:" + port)
                .withTimeout(Duration.ofSeconds(5))
                .withRetry(RetryPolicy.none());
    }

    static OtlpReceiver receiver(OtlpProtocol protocol) {
        return OtlpReceiver.of(protocol).withAnyPort();
    }
}
