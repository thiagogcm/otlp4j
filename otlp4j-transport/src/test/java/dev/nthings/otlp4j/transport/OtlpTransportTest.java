package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.LOGS;
import static dev.nthings.otlp4j.core.signal.Signal.METRICS;
import static dev.nthings.otlp4j.core.signal.Signal.PROFILES;
import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.TransportFixtures;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// An exporter and a receiver talking to each other over a real connection.
@Timeout(60)
@DisplayName("OTLP transport")
class OtlpTransportTest {

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    private static OtlpServer server(OtlpProtocol protocol, SignalConsumer<TracesData> consumer) {
        return cleanup.server(Loopback.receiver(protocol).open(SignalConsumers.of(TRACES, consumer)));
    }

    private static OtlpClient client(OtlpProtocol protocol, OtlpServer server) {
        return cleanup.client(Loopback.exporter(protocol, server.port()).open());
    }

    @DisplayName("round-trips every signal losslessly")
    @ParameterizedTest
    @EnumSource
    void roundTripsEverySignal(OtlpProtocol protocol) throws InterruptedException {
        var received = new CopyOnWriteArrayList<SignalData>();
        var consumers = SignalConsumers.of(TRACES, Consumers.collecting(received))
                .with(METRICS, Consumers.collecting(received))
                .with(LOGS, Consumers.collecting(received))
                .with(PROFILES, Consumers.collecting(received));
        var client = client(protocol, cleanup.server(Loopback.receiver(protocol).open(consumers)));
        var sent = List.of(
                TransportFixtures.richTraceData(), TransportFixtures.richMetricsData(),
                TransportFixtures.richLogsData(), TransportFixtures.profilesData());

        for (var batch : sent) {
            assertThat(client.export(batch)).isInstanceOf(DeliveryResult.Accepted.class);
        }

        assertThat(received).isEqualTo(sent);
    }

    @DisplayName("gzip compression round-trips")
    @ParameterizedTest
    @EnumSource
    void gzipRoundTrips(OtlpProtocol protocol) throws InterruptedException {
        var received = new CopyOnWriteArrayList<TracesData>();
        var server = server(protocol, Consumers.collecting(received));
        var client = cleanup.client(
                Loopback.exporter(protocol, server.port()).withCompression(Compression.GZIP).open());
        var sent = TransportFixtures.richTraceData();

        assertThat(client.export(sent)).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(received).containsExactly(sent);
    }

    @DisplayName("propagates partial success")
    @ParameterizedTest
    @EnumSource
    void propagatesPartialSuccess(OtlpProtocol protocol) throws InterruptedException {
        var server = server(protocol, (_, _) -> DeliveryResult.partial(1, "one span rejected"));

        var result = client(protocol, server).export(Fixtures.traceData(
                Fixtures.span("kept", Span.Kind.INTERNAL), Fixtures.span("rejected", Span.Kind.INTERNAL)));

        assertThat(result).isEqualTo(DeliveryResult.partial(1, "one span rejected"));
    }

    @DisplayName("configured headers reach the consumer alongside the telemetry")
    @ParameterizedTest
    @EnumSource
    void headersReachTheConsumer(OtlpProtocol protocol) throws InterruptedException {
        var headers = new AtomicReference<Map<String, List<String>>>();
        var server = server(protocol, (context, _) -> {
            headers.set(context.metadata().headers());
            return DeliveryResult.accepted();
        });
        var client = cleanup.client(Loopback.exporter(protocol, server.port())
                .withHeader("authorization", "Bearer token").open());

        assertThat(client.export(TransportFixtures.richTraceData())).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(headers.get()).containsEntry("authorization", List.of("Bearer token"));
    }

    @DisplayName("what a consumer throws, and a signal without a consumer, tell the sender to try again")
    @ParameterizedTest
    @EnumSource
    void failuresOfTheReceiverAreRetryable(OtlpProtocol protocol) throws InterruptedException {
        var client = client(protocol, server(protocol, (_, _) -> {
            throw new IOException("disk full");
        }));

        for (var batch : List.of(TransportFixtures.richTraceData(), TransportFixtures.richLogsData())) {
            assertThat(client.export(batch)).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
                assertThat(rejected.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
            });
        }
    }

    @DisplayName("gRPC: a consumer that throws an Error gives its admission permit back")
    @Test
    void aFatalConsumerErrorReleasesItsAdmissionPermit() throws InterruptedException {
        var throwing = new AtomicBoolean(true);
        var server = cleanup.server(Loopback.receiver(OtlpProtocol.GRPC).withMaxInFlightRequests(1)
                .open(SignalConsumers.of(TRACES, (_, _) -> {
                    if (throwing.getAndSet(false)) {
                        throw new StackOverflowError("simulated");
                    }
                    return DeliveryResult.accepted();
                })));
        var client = client(OtlpProtocol.GRPC, server);
        var traces = Fixtures.traceData(Fixtures.span("op", Span.Kind.SERVER));

        // The Error escapes the dispatcher, so the receiver answers with a non-retryable gRPC status
        // the exporter reports as a permanent rejection.
        assertThat(client.export(traces)).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected ->
                assertThat(rejected.disposition()).isEqualTo(Disposition.PERMANENT));

        assertThat(client.export(traces)).isInstanceOf(DeliveryResult.Accepted.class);
    }

    @DisplayName("gRPC: bounds a client-requested deadline to the configured cap and honours a shorter one")
    @Test
    void boundsClientRequestedDeadline() throws InterruptedException {
        var seen = new AtomicReference<Deadline>();
        var server = cleanup.server(Loopback.receiver(OtlpProtocol.GRPC).withRequestTimeout(Duration.ofSeconds(5))
                .open(SignalConsumers.of(TRACES, (context, _) -> {
                    seen.set(context.deadline());
                    return DeliveryResult.accepted();
                })));
        var exporter = Loopback.exporter(OtlpProtocol.GRPC, server.port());
        var clock = Clock.systemUTC();

        cleanup.client(exporter.withTimeout(Duration.ofHours(1)).open()).export(TransportFixtures.richTraceData());
        assertThat(seen.get().remaining(clock)).isPositive().isLessThanOrEqualTo(Duration.ofSeconds(5));

        cleanup.client(exporter.withTimeout(Duration.ofSeconds(2)).open()).export(TransportFixtures.richTraceData());
        assertThat(seen.get().remaining(clock)).isPositive().isLessThanOrEqualTo(Duration.ofSeconds(2));
    }
}
