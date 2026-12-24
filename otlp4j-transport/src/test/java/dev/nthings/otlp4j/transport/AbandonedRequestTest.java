package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// A consumer learns that nobody waits for its result any more, whether the receiver ran out of patience
/// or the client did.
@Timeout(60)
@DisplayName("abandoned requests")
class AbandonedRequestTest {

    private static final TracesData BATCH = Fixtures.traceData(Fixtures.span("op", Span.Kind.SERVER));

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    /// Completes when the consumer, which never answers, is interrupted.
    private final CompletableFuture<Void> cancelled = new CompletableFuture<>();

    @DisplayName("a request that outlasts the request timeout is cancelled and its client told to retry")
    @ParameterizedTest
    @EnumSource
    void receiverTimeLimit(OtlpProtocol protocol) throws Exception {
        var server = server(protocol, Duration.ofMillis(200));

        var result = client(protocol, server, Duration.ofSeconds(10))
                .export(BATCH);

        assertThat(result).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected ->
                assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE));
        cancelled.get(5, TimeUnit.SECONDS);
    }

    @DisplayName("a request whose client gives up is cancelled")
    @ParameterizedTest
    @EnumSource
    void clientGivesUp(OtlpProtocol protocol) throws Exception {
        var server = server(protocol, Duration.ofSeconds(30));

        client(protocol, server, Duration.ofMillis(300)).export(BATCH);

        cancelled.get(5, TimeUnit.SECONDS);
    }

    private OtlpServer server(OtlpProtocol protocol, Duration requestTimeout) {
        return cleanup.server(Loopback.receiver(protocol).withRequestTimeout(requestTimeout)
                .open(SignalConsumers.of(TRACES, (_, _) -> {
                    try {
                        return Consumers.await(new CompletableFuture<>());
                    } catch (InterruptedException interrupted) {
                        cancelled.complete(null);
                        throw interrupted;
                    }
                })));
    }

    private static OtlpClient client(OtlpProtocol protocol, OtlpServer server, Duration timeout) {
        return cleanup.client(Loopback.exporter(protocol, server.port()).withTimeout(timeout).open());
    }
}
