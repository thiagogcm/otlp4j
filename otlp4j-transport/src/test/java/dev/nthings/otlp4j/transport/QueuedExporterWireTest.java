package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// A gateway whose exporters have a queue, in front of real destinations. The tests of the queue itself are in the core
/// module.
///
/// Each queue attempt makes two quick attempts on the wire. Batching is off, so that a payload is a request.
@Timeout(60)
@DisplayName("Queued OTLP exporter")
class QueuedExporterWireTest {

    private static final Duration PROMPT = Duration.ofSeconds(5);
    private static final int WIRE_ATTEMPTS = 2;

    private static final TracesData BATCH = Fixtures.traceData(Fixtures.span("op", Span.Kind.SERVER));

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    private static OtlpExporter toward(OtlpProtocol protocol, SignalConsumer<TracesData> destination) {
        var server = cleanup.server(Loopback.receiver(protocol).open(SignalConsumers.of(TRACES, destination)));
        return Loopback.exporter(protocol, server.port())
                .withRetry(new RetryPolicy(WIRE_ATTEMPTS, every(Duration.ofMillis(5)), true))
                .withQueue(QueuePolicy.defaults().withoutBatching().withRedelivery(
                        new RedeliveryPolicy(every(Duration.ofMillis(20)), Duration.ofSeconds(30))));
    }

    private static BackoffPolicy every(Duration delay) {
        return new BackoffPolicy(delay, 1.0, 0.0, delay);
    }

    @DisplayName("an outage longer than the wire budget loses nothing: the sender is acked and the data arrives once")
    @ParameterizedTest
    @EnumSource
    void outageSurvival(OtlpProtocol protocol) throws InterruptedException {
        var down = new AtomicBoolean(true);
        var refusals = new AtomicInteger();
        var received = new CopyOnWriteArrayList<TracesData>();
        var destination = toward(protocol, (_, payload) -> {
            if (down.get()) {
                refusals.incrementAndGet();
                return DeliveryResult.retryable("outage");
            }
            received.add(payload.data());
            return DeliveryResult.accepted();
        });
        var builder = Gateway.builder();
        var in = builder.receiver(Loopback.receiver(protocol));
        builder.traces().from(in).to("destination", destination);
        var gateway = cleanup.server(builder.start());
        var sender = cleanup.client(Loopback.exporter(protocol, gateway.port(in)).open());

        assertThat(sender.export(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);
        await().atMost(PROMPT).until(() -> refusals.get() > 2 * WIRE_ATTEMPTS);
        down.set(false);

        assertThat(gateway.flush(PROMPT).isSuccess()).isTrue();
        assertThat(received).containsExactly(BATCH);
    }

    @DisplayName("a destination that never answers does not hold back the healthy one")
    @ParameterizedTest
    @EnumSource
    void isolationBetweenDestinations(OtlpProtocol protocol) throws InterruptedException {
        var answer = new CompletableFuture<DeliveryResult>();
        var received = new CopyOnWriteArrayList<TracesData>();
        var builder = Gateway.builder();
        var in = builder.receiver(Loopback.receiver(protocol));
        builder.traces().from(in)
                .to("dead", toward(protocol, (_, _) -> Consumers.await(answer)))
                .to("healthy", toward(protocol, Consumers.collecting(received)));
        var gateway = cleanup.server(builder.start());
        var sender = cleanup.client(Loopback.exporter(protocol, gateway.port(in)).open());

        // More than the dead destination has workers for.
        for (var i = 0; i < 20; i++) {
            assertThat(sender.export(BATCH)).isInstanceOf(DeliveryResult.Accepted.class);
        }

        await().atMost(PROMPT).until(() -> received.size() == 20);
        // Lets the gateway stop without waiting for what is in the queue of the dead destination.
        answer.complete(DeliveryResult.accepted());
    }
}
