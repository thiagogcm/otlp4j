package dev.nthings.otlp4j.transport.internal;

import java.time.Clock;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.Tls;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/// Lifecycle contract for [ArmeriaOtlpServer] in isolation, across the gRPC-only, HTTP-only, and
/// dual-protocol configurations.
@Timeout(60)
@DisplayName("ArmeriaOtlpServer lifecycle")
class ArmeriaOtlpServerLifecycleTest {

    private static final Provenance PROV =
            new Provenance(ComponentId.parse("sink"), ComponentKind.EXPORTER, SignalDescriptor.TRACES);

    private static final PayloadDispatch NO_OP = new PayloadDispatch() {
        @Override
        public CompletionStage<DeliveryResult> dispatch(ConsumeContext context, Payload<?> payload) {
            return CompletableFuture.completedStage(DeliveryResult.accepted(PROV));
        }
    };

    private static final Set<OtlpProtocol> GRPC = EnumSet.of(OtlpProtocol.GRPC);
    private static final Set<OtlpProtocol> HTTP = EnumSet.of(OtlpProtocol.HTTP_PROTOBUF);

    private static ArmeriaOtlpServer server(OtlpReceiverConfig config, PayloadDispatch dispatch, Set<OtlpProtocol> protocols) {
        var served = new OtlpReceiverConfig(protocols, config.bindHost(), config.port(), config.tls(), config.clientAuth(),
                config.maxInboundMessageSizeBytes(), config.maxClientTimeout(), config.maxInFlightRequests(),
                config.maxInFlightBytes(), config.throttleRetryAfter());
        return new ArmeriaOtlpServer(ComponentId.parse("otlp"), served, dispatch, GatewayMetrics.noop(), Clock.systemUTC());
    }
    private static final Set<OtlpProtocol> BOTH = EnumSet.of(OtlpProtocol.GRPC, OtlpProtocol.HTTP_PROTOBUF);

    private static OtlpReceiverConfig ephemeral() {
        return OtlpReceiverConfig.builder().port(0).build();
    }

    @DisplayName("an empty protocol set is rejected")
    @Test
    void emptyProtocolsRejected() {
        assertThatThrownBy(() -> server(ephemeral(), NO_OP, Set.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least one protocol");
    }

    @DisplayName("shutdown before start is a safe no-op")
    @Test
    void shutdownBeforeStartIsANoOp() {
        var server = server(ephemeral(), NO_OP, GRPC);
        var shutdown = server.shutdown(Duration.ZERO);
        shutdown.toCompletableFuture().join();
        assertThat(server.shutdown(Duration.ofSeconds(1)) == shutdown).isTrue();
        assertThatThrownBy(server::start).isInstanceOf(IllegalStateException.class);
    }

    @DisplayName("a second start keeps the bound server")
    @Test
    void secondStartKeepsTheBoundServer() throws Exception {
        var server = server(ephemeral(), NO_OP, GRPC);
        server.start();
        try {
            var port = server.port();
            server.start();
            assertThat(server.isStarted()).isTrue();
            assertThat(server.port()).isPositive().isEqualTo(port);
        } finally {
            server.shutdown(Duration.ofSeconds(5)).toCompletableFuture().join();
        }
    }

    @DisplayName("SystemTrust TLS is rejected for a server")
    @Test
    void systemTrustRejected() {
        var server = server(
                OtlpReceiverConfig.builder().port(0).tls(Tls.systemTrust()).build(), NO_OP, GRPC);
        assertThatThrownBy(server::start)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SystemTrust");
    }

    @DisplayName("in-memory server TLS missing the key is rejected")
    @Test
    void incompleteInlineRejected() {
        var server = server(
                OtlpReceiverConfig.builder().port(0)
                        .tls(Tls.custom(new byte[] {1, 2, 3}, (byte[]) null, null)).build(),
                NO_OP, HTTP);
        assertThatThrownBy(server::start)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("certificate and a key");
    }

    @DisplayName("Custom server TLS missing the key is rejected")
    @Test
    void incompleteCustomRejected() {
        var server = server(
                OtlpReceiverConfig.builder().port(0)
                        .tls(Tls.custom(Path.of("server.crt"), null, null)).build(),
                NO_OP, GRPC);
        assertThatThrownBy(server::start)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("certificate and a key");
    }
}
