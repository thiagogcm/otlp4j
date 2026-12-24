package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// A request in flight when a receiver shuts down still gets its result, and then the port refuses connections.
@Timeout(60)
@DisplayName("graceful shutdown")
class GracefulShutdownTest {

    private static final TracesData BATCH = Fixtures.traceData(Fixtures.span("op", Span.Kind.SERVER));

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @DisplayName("a server that has shut down refuses connections")
    @ParameterizedTest
    @EnumSource
    void aServerThatHasShutDownRefusesConnections(OtlpProtocol protocol) throws Exception {
        var server = server(protocol, Consumers.accepting());
        var client = client(protocol, server);
        assertThat(client.export(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);

        server.shutdown(Duration.ofSeconds(20));

        assertThat(client(protocol, server).export(BATCH))
                .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected ->
                        assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE));
    }

    @DisplayName("a request in flight when shutdown begins drains to its real result")
    @ParameterizedTest
    @EnumSource
    void aRequestInFlightIsAnswered(OtlpProtocol protocol) throws Exception {
        var entered = new CountDownLatch(1);
        var gate = new CompletableFuture<DeliveryResult>();
        var server = server(protocol, Consumers.gated(entered::countDown, gate));
        var client = client(protocol, server);

        var inFlight = Background.call(() -> client.export(BATCH));
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        var shutdown = Background.runUntilItWaits(() -> server.shutdown(Duration.ofSeconds(20)));
        gate.complete(DeliveryResult.accepted());

        assertThat(inFlight.get(20, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Accepted.class);
        shutdown.get(20, TimeUnit.SECONDS);
    }

    private static OtlpServer server(OtlpProtocol protocol, SignalConsumer<TracesData> consumer) {
        return cleanup.server(Loopback.receiver(protocol).open(SignalConsumers.of(TRACES, consumer)));
    }

    private static OtlpClient client(OtlpProtocol protocol, OtlpServer server) {
        return cleanup.client(Loopback.exporter(protocol, server.port()).open());
    }
}
