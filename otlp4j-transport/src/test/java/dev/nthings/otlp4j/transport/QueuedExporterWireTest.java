package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayLifecycleException;
import dev.nthings.otlp4j.service.ReceiverHandle;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// The queue and redelivery of an exporter against real receivers, over both protocols.
///
/// Each queue attempt makes two quick attempts on the wire, so an outage outlasts them. Batching is off, so that a payload
/// is a request.
@Timeout(60)
class QueuedExporterWireTest {

    private static final Duration PROMPT = Duration.ofSeconds(5);

    /// The wire attempt: two tries a few milliseconds apart, so one queue attempt costs almost nothing.
    private static final RetryPolicy SHORT_WIRE_RETRY = new RetryPolicy(
            2, new BackoffPolicy(Duration.ofMillis(5), 1.0, 0.0, Duration.ofMillis(5)), true);

    private static final QueuePolicy QUEUE = QueuePolicy.defaults().withoutBatching()
            .withRedelivery(redelivery(20, 30_000));

    /// What a queue counts for a payload beside its bytes.
    private static final int QUEUE_ENTRY_BYTES = 384;

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    /// The receiver of the gateway under test.
    private ReceiverHandle in;

    private final List<CompletableFuture<DeliveryResult>> hung = new CopyOnWriteArrayList<>();

    @AfterEach
    void releaseHungRequests() {
        for (var request : hung) {
            request.complete(DeliveryResult.accepted());
        }
    }

    private static RedeliveryPolicy redelivery(long initialMillis, long elapsedMillis) {
        return new RedeliveryPolicy(
                new BackoffPolicy(Duration.ofMillis(initialMillis), 1.0, 0.0, Duration.ofMillis(initialMillis)),
                Duration.ofMillis(elapsedMillis));
    }

    /// A destination whose answer a test changes while it runs.
    private final class Destination implements SignalConsumer<TracesData> {

        enum Mode { ACCEPT, RETRYABLE, PERMANENT, HANG, THROTTLE_ONCE, THROTTLE_FOREVER }

        volatile Mode mode = Mode.ACCEPT;
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger accepted = new AtomicInteger();
        final AtomicLong acceptedItems = new AtomicLong();
        final List<Long> callTimes = new CopyOnWriteArrayList<>();
        final OtlpServer server;

        Destination(OtlpProtocol protocol, Mode mode) {
            this.mode = mode;
            this.server = cleanup.server(Loopback.receiver(protocol).open(SignalConsumers.of(TRACES, this)));
        }

        int port() {
            return server.port();
        }

        @Override
        public DeliveryResult consume(ConsumeContext context, Payload<TracesData> data) {
            var call = calls.incrementAndGet();
            callTimes.add(System.nanoTime());
            return switch (mode) {
                case ACCEPT -> {
                    accepted.incrementAndGet();
                    acceptedItems.addAndGet(data.itemCount());
                    yield DeliveryResult.accepted();
                }
                case RETRYABLE -> DeliveryResult.retryable("outage");
                case PERMANENT -> DeliveryResult.permanent("bad");
                case THROTTLE_ONCE -> {
                    if (call == 1) {
                        yield DeliveryResult.throttled(Duration.ofMillis(400), "slow down");
                    }
                    accepted.incrementAndGet();
                    acceptedItems.addAndGet(data.itemCount());
                    yield DeliveryResult.accepted();
                }
                case THROTTLE_FOREVER -> DeliveryResult.throttled(Duration.ofHours(1), "come back tomorrow");
                case HANG -> {
                    var never = new CompletableFuture<DeliveryResult>();
                    hung.add(never);
                    yield never.join();
                }
            };
        }
    }

    private static OtlpExporter toward(OtlpProtocol protocol, Destination destination) {
        return Loopback.exporter(protocol, destination.port())
                .withRetry(SHORT_WIRE_RETRY)
                .withQueue(QUEUE);
    }

    private static QueuePolicy redelivering(long initialMillis, long elapsedMillis) {
        return QUEUE.withRedelivery(redelivery(initialMillis, elapsedMillis));
    }

    private static long requestBytes(int spans) {
        return OtlpPayloadCodec.of(TRACES).sizeOf(Payload.of(spans(spans)));
    }

    /// A gateway that receives over `protocol`, with one pipeline to `exporters`.
    private Gateway gateway(OtlpProtocol protocol, RecordingGatewayMetrics metrics, OtlpExporter... exporters) {
        var builder = Gateway.builder().reportMetrics(metrics);
        in = builder.receiver(Loopback.receiver(protocol));
        var pipeline = builder.traces().from(in);
        for (var i = 0; i < exporters.length; i++) {
            pipeline.to("destination-" + i, exporters[i]);
        }
        return cleanup.server(builder.start());
    }

    private OtlpClient sender(OtlpProtocol protocol, Gateway gateway) {
        return cleanup.client(Loopback.exporter(protocol, gateway.port(in)).open());
    }

    private static TracesData spans(int count) {
        var spans = new Span[count];
        for (var i = 0; i < count; i++) {
            spans[i] = Fixtures.span("span-" + i, Span.Kind.SERVER);
        }
        return Fixtures.traceData(spans);
    }

    private static DeliveryResult send(OtlpClient sender, int spans) throws InterruptedException {
        return sender.export(spans(spans));
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("an outage longer than the wire budget loses nothing: the sender is acked and the data arrives once")
    void outageSurvival(OtlpProtocol protocol) throws Exception {
        var destination = new Destination(protocol, Destination.Mode.RETRYABLE);
        var metrics = new RecordingGatewayMetrics();
        var gateway = gateway(protocol, metrics, toward(protocol, destination));
        var sender = sender(protocol, gateway);

        var begun = System.nanoTime();
        var ack = send(sender, 3);
        assertThat(ack).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(PROMPT);

        // Far more attempts than the wire budget of two: the queue, not the wire, is carrying it.
        await().atMost(PROMPT).until(() -> destination.calls.get() >= 12);
        destination.mode = Destination.Mode.ACCEPT;
        await().atMost(PROMPT).until(() -> destination.acceptedItems.get() == 3);
        Thread.sleep(300);

        assertThat(destination.accepted).hasValue(1);
        assertThat(destination.acceptedItems).hasValue(3);
        assertThat(gateway.flush(PROMPT).isSuccess()).isTrue();
        assertThat(metrics.counterValue("otlp4j.exporter.queue.lost.items")).isZero();
        assertThat(metrics.counterValue("otlp4j.exporter.queue.refused.items")).isZero();
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a destination that never answers does not hold back the healthy one")
    void isolationBetweenDestinations(OtlpProtocol protocol) throws InterruptedException {
        var dead = new Destination(protocol, Destination.Mode.HANG);
        var healthy = new Destination(protocol, Destination.Mode.ACCEPT);
        var gateway = gateway(protocol, new RecordingGatewayMetrics(),
                toward(protocol, dead).withTimeout(Duration.ofMillis(400)), toward(protocol, healthy));
        var sender = sender(protocol, gateway);

        var begun = System.nanoTime();
        for (var i = 0; i < 20; i++) {
            assertThat(send(sender, 2)).isInstanceOf(DeliveryResult.Accepted.class);
        }
        await().atMost(PROMPT).until(() -> healthy.acceptedItems.get() == 40);

        assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(PROMPT);
        assertThat(healthy.accepted).hasValue(20);
        assertThat(dead.accepted).hasValue(0);
        assertThat(dead.calls.get()).isGreaterThan(0);
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a full queue is a retryable refusal with a hint upstream, counted as refused and never as lost")
    void fullQueueRefusesTheSender(OtlpProtocol protocol) throws InterruptedException {
        var dead = new Destination(protocol, Destination.Mode.HANG);
        var metrics = new RecordingGatewayMetrics();
        var gateway = gateway(protocol, metrics, toward(protocol, dead)
                .withRetry(RetryPolicy.none())
                .withTimeout(Duration.ofSeconds(30))
                .withQueue(QUEUE.withConsumers(1)
                        .withCapacityBytes(2 * QUEUE_ENTRY_BYTES + requestBytes(4))));
        var sender = sender(protocol, gateway);

        assertThat(send(sender, 1)).isInstanceOf(DeliveryResult.Accepted.class);
        await().atMost(PROMPT).until(() -> dead.calls.get() == 1);
        assertThat(send(sender, 1)).isInstanceOf(DeliveryResult.Accepted.class);
        var refusal = send(sender, 4);

        assertThat(refusal).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
            assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
            assertThat(rejected.retryAfter()).isNotNull();
        });
        assertThat(metrics.counterValue("otlp4j.exporter.queue.refused.items")).isEqualTo(4);
        assertThat(metrics.gaugeValue("otlp4j.exporter.queue.bytes")).isEqualTo(2 * (QUEUE_ENTRY_BYTES + requestBytes(1)));

        // The sender owns that retry. Once the destination answers, the flush report holds no trace of it.
        dead.mode = Destination.Mode.ACCEPT;
        hung.forEach(request -> request.complete(DeliveryResult.accepted()));
        var report = gateway.flush(PROMPT);
        assertThat(report.isSuccess()).isTrue();
        assertThat(metrics.counterValue("otlp4j.exporter.queue.lost.items")).isZero();
        assertThat(metrics.gaugeValue("otlp4j.exporter.queue.bytes")).isZero();
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a request that outlasts the redelivery budget is lost once, in the report and the metric")
    void budgetExpiryLosesTheRequestOnce(OtlpProtocol protocol) throws InterruptedException {
        var destination = new Destination(protocol, Destination.Mode.RETRYABLE);
        var metrics = new RecordingGatewayMetrics();
        var gateway = gateway(protocol, metrics,
                toward(protocol, destination).withQueue(redelivering(20, 250)));
        var sender = sender(protocol, gateway);

        assertThat(send(sender, 5)).isInstanceOf(DeliveryResult.Accepted.class);
        var report = gateway.flush(PROMPT);

        assertThat(report.rejectedItems()).isEqualTo(5);
        assertThat(report.failedBatches()).isEqualTo(1);
        assertThat(metrics.counterValue("otlp4j.exporter.queue.lost.items")).isEqualTo(5);
        assertThat(gateway.flush(PROMPT).isSuccess()).isTrue();
        assertThat(metrics.counterValue("otlp4j.exporter.queue.lost.items")).isEqualTo(5);
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a permanent rejection is not retried")
    void permanentFailureIsNotRetried(OtlpProtocol protocol) throws InterruptedException {
        var destination = new Destination(protocol, Destination.Mode.PERMANENT);
        var metrics = new RecordingGatewayMetrics();
        var gateway = gateway(protocol, metrics, toward(protocol, destination));
        var sender = sender(protocol, gateway);

        assertThat(send(sender, 2)).isInstanceOf(DeliveryResult.Accepted.class);
        var report = gateway.flush(PROMPT);

        assertThat(destination.calls).hasValue(1);
        assertThat(report.rejectedItems()).isEqualTo(2);
        assertThat(metrics.counterValue("otlp4j.exporter.queue.lost.items")).isEqualTo(2);
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a retry-after hint longer than the backoff is honoured")
    void retryAfterHintIsHonoured(OtlpProtocol protocol) throws InterruptedException {
        var destination = new Destination(protocol, Destination.Mode.THROTTLE_ONCE);
        var gateway = gateway(protocol, new RecordingGatewayMetrics(),
                toward(protocol, destination).withRetry(RetryPolicy.none()).withQueue(redelivering(5, 30_000)));
        var sender = sender(protocol, gateway);

        assertThat(send(sender, 1)).isInstanceOf(DeliveryResult.Accepted.class);
        gateway.flush(PROMPT);

        assertThat(destination.calls).hasValue(2);
        var gap = Duration.ofNanos(destination.callTimes.get(1) - destination.callTimes.get(0));
        // HTTP carries whole seconds, so its hint rounds up to at least what the server meant.
        assertThat(gap).isGreaterThanOrEqualTo(Duration.ofMillis(380));
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a hint that would pass the redelivery budget gives up at once")
    void hintBeyondTheBudgetGivesUpImmediately(OtlpProtocol protocol) throws InterruptedException {
        var destination = new Destination(protocol, Destination.Mode.THROTTLE_FOREVER);
        var metrics = new RecordingGatewayMetrics();
        var gateway = gateway(protocol, metrics,
                toward(protocol, destination).withRetry(RetryPolicy.none()).withQueue(redelivering(5, 2_000)));
        var sender = sender(protocol, gateway);

        assertThat(send(sender, 3)).isInstanceOf(DeliveryResult.Accepted.class);
        var begun = System.nanoTime();
        var report = gateway.flush(PROMPT);

        assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(Duration.ofSeconds(2));
        assertThat(destination.calls).hasValue(1);
        assertThat(report.rejectedItems()).isEqualTo(3);
        assertThat(metrics.counterValue("otlp4j.exporter.queue.lost.items")).isEqualTo(3);
    }

    @Test
    @DisplayName("shutdown gives a waiting request and the queued ones one attempt each and finishes in its budget")
    void shutdownAttemptsEachRequestOnce() throws InterruptedException {
        var destination = new Destination(OtlpProtocol.GRPC, Destination.Mode.RETRYABLE);
        var metrics = new RecordingGatewayMetrics();
        var gateway = gateway(OtlpProtocol.GRPC, metrics, toward(OtlpProtocol.GRPC, destination)
                .withRetry(RetryPolicy.none())
                .withQueue(redelivering(60_000, 600_000).withConsumers(1)));
        var sender = sender(OtlpProtocol.GRPC, gateway);

        send(sender, 1);
        await().atMost(PROMPT).until(() -> destination.calls.get() == 1);
        send(sender, 2);
        send(sender, 4);

        var begun = System.nanoTime();
        assertThatThrownBy(() -> gateway.shutdown(Duration.ofSeconds(10)))
                .isInstanceOf(GatewayLifecycleException.class);

        // 1 + 1 for the request that was waiting, 1 for each that was queued.
        assertThat(destination.calls).hasValue(4);
        assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(Duration.ofSeconds(8));
        assertThat(metrics.counterValue("otlp4j.exporter.queue.lost.items")).isEqualTo(7);
    }

    @Test
    @DisplayName("shutdown finishes within its budget with a destination that never answers, and surfaces the loss")
    void shutdownWithADeadDestination() throws InterruptedException {
        var dead = new Destination(OtlpProtocol.GRPC, Destination.Mode.HANG);
        var metrics = new RecordingGatewayMetrics();
        var gateway = gateway(OtlpProtocol.GRPC, metrics, toward(OtlpProtocol.GRPC, dead)
                .withRetry(RetryPolicy.none())
                .withTimeout(Duration.ofSeconds(60))
                .withQueue(QUEUE.withConsumers(1)));
        var sender = sender(OtlpProtocol.GRPC, gateway);

        send(sender, 1);
        await().atMost(PROMPT).until(() -> dead.calls.get() == 1);
        send(sender, 2);

        var begun = System.nanoTime();
        assertThatThrownBy(() -> gateway.shutdown(Duration.ofSeconds(2))).isInstanceOf(GatewayLifecycleException.class);

        assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(Duration.ofSeconds(8));
        assertThat(metrics.counterValue("otlp4j.exporter.queue.lost.items")).isGreaterThanOrEqualTo(2);
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("without a queue the exporter relays a downstream failure to the sender synchronously")
    void withoutAQueueTheSenderWaits(OtlpProtocol protocol) throws InterruptedException {
        var destination = new Destination(protocol, Destination.Mode.RETRYABLE);
        var gateway = gateway(protocol, new RecordingGatewayMetrics(),
                toward(protocol, destination).withRetry(RetryPolicy.none()).withoutQueue());
        var sender = sender(protocol, gateway);

        var failed = send(sender, 1);
        assertThat(failed).isInstanceOfSatisfying(DeliveryResult.Rejected.class,
                rejected -> assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE));
        assertThat(destination.calls).hasValue(1);

        destination.mode = Destination.Mode.ACCEPT;
        var delivered = send(sender, 2);
        // The ack comes after the destination took it, not before.
        assertThat(delivered).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(destination.acceptedItems).hasValue(2);
    }

    @ParameterizedTest
    @EnumSource
    @DisplayName("a client has no queue: the caller gets the result of the wire attempt")
    void aClientHasNoQueue(OtlpProtocol protocol) throws InterruptedException {
        var destination = new Destination(protocol, Destination.Mode.RETRYABLE);
        var client = cleanup.client(toward(protocol, destination).open());

        var result = client.export(spans(1));

        assertThat(result).isInstanceOfSatisfying(DeliveryResult.Rejected.class,
                rejected -> assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE));
        // Exactly the wire retry budget and nothing redelivered behind the caller's back.
        assertThat(destination.calls).hasValue(2);
    }
}
