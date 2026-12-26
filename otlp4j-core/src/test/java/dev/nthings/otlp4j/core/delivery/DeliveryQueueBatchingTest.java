package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.ANYONE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.QUEUE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.SPANS;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.UNTRACKED;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.flushed;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.stopped;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.traces;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.TraceContext;
import dev.nthings.otlp4j.core.delivery.storage.MemoryStorage;
import dev.nthings.otlp4j.core.delivery.storage.PayloadSizer;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/// How the queue merges payloads into requests. A span weighs one byte, so every size reads in spans.
class DeliveryQueueBatchingTest {

    /// Longer than any test, so that only size, a flush or a shutdown can make a batch ready.
    private static final Duration NEVER = Duration.ofHours(1);

    private final DeliverySupport.Recording next = new DeliverySupport.Recording();
    private final DeliverySupport.Measured measured = new DeliverySupport.Measured();
    private final CountDownLatch gate = new CountDownLatch(1);
    private final List<DeliveryQueue<TracesData>> started = new CopyOnWriteArrayList<>();

    @AfterEach
    void stopQueues() {
        gate.countDown();
        started.forEach(DeliverySupport::stopped);
    }

    private DeliveryQueue<TracesData> started(BatchPolicy batch) {
        return started(100, batch, SPANS, next);
    }

    private DeliveryQueue<TracesData> started(
            long capacity, BatchPolicy batch, PayloadSizer<TracesData> sizer, SignalConsumer<TracesData> next) {
        var q = new DeliveryQueue<>(
                new QueuePolicy(capacity, 1, OverflowPolicy.FAIL, batch, null, null), UNTRACKED,
                sizer, new MemoryStorage<>(), next, QUEUE,
                measured.metrics());
        q.start();
        started.add(q);
        return q;
    }

    private static BatchPolicy batches(long min, long max, Duration timeout, String... keys) {
        return new BatchPolicy(min, max, timeout, Set.of(keys));
    }

    private List<Long> requestSizes() {
        return next.received().stream().map(Payload::itemCount).toList();
    }

    @Test
    void aBatchIsDeliveredOnceItReachesTheMinimumSize() {
        var q = started(batches(5, 10, NEVER));

        q.offer(ANYONE, traces(2));
        q.offer(ANYONE, traces(3));

        await().atMost(2, TimeUnit.SECONDS).untilAsserted(() -> assertThat(requestSizes()).containsExactly(5L));
        assertThat(next.received().getFirst().data().spans()).hasSize(5);
    }

    @Test
    void aBatchBelowTheMinimumIsDeliveredAfterTheFlushTimeout() {
        var q = started(batches(50, 50, Duration.ofMillis(50)));

        q.offer(ANYONE, traces(2));
        q.offer(ANYONE, traces(1));

        await().atMost(2, TimeUnit.SECONDS).untilAsserted(() -> assertThat(next.totalItems()).isEqualTo(3));
        assertThat(measured.waits()).singleElement().satisfies(
                wait -> assertThat(wait).isGreaterThanOrEqualTo(Duration.ofMillis(50).toNanos()));
    }

    @Test
    void payloadsArrivingWhileEveryWorkerIsBusyShareTheNextRequest() {
        var q = started(batches(1, 4, NEVER));
        next.gate(gate);
        q.offer(ANYONE, traces(1));
        await().atMost(2, TimeUnit.SECONDS).until(() -> next.received().size() == 1);

        for (var i = 0; i < 6; i++) {
            q.offer(ANYONE, traces(1));
        }
        gate.countDown();
        flushed(q);

        assertThat(requestSizes()).containsExactly(1L, 4L, 2L);
    }

    @Test
    void flushAndShutdownDeliverABatchThatIsStillFilling() {
        var q = started(batches(50, 50, NEVER));

        q.offer(ANYONE, traces(2));
        assertThat(flushed(q).isSuccess()).isTrue();
        assertThat(requestSizes()).containsExactly(2L);

        q.offer(ANYONE, traces(3));
        assertThat(stopped(q).isSuccess()).isTrue();
        assertThat(requestSizes()).containsExactly(2L, 3L);
    }

    @Test
    void onlyPayloadsWithEqualPartitionHeadersShareARequest() {
        var delivered = new CopyOnWriteArrayList<Map.Entry<ClientMetadata, Long>>();
        var q = started(100, batches(50, 50, NEVER, "X-Tenant"), SPANS, (context, payload) -> {
            delivered.add(Map.entry(context.metadata(), payload.itemCount()));
            return DeliveryResult.accepted();
        });

        q.offer(from(headers(Map.of("x-tenant", List.of("a"), "x-request", List.of("1")))), traces(1));
        q.offer(from(headers(Map.of("x-tenant", List.of("b")))), traces(2));
        q.offer(from(headers(Map.of("x-tenant", List.of("a"), "x-request", List.of("2")))), traces(3));
        q.offer(from(headers(Map.of("x-request", List.of("3")))), traces(5));
        flushed(q);

        // The other headers describe one sender, not the batch.
        assertThat(delivered).containsExactlyInAnyOrder(
                Map.entry(headers(Map.of("x-tenant", List.of("a"))), 4L),
                Map.entry(headers(Map.of("x-tenant", List.of("b"))), 2L),
                Map.entry(ClientMetadata.empty(), 5L));
    }

    private static ClientMetadata headers(Map<String, List<String>> headers) {
        return new ClientMetadata(headers);
    }

    private static ConsumeContext from(ClientMetadata client, TraceContext... origins) {
        return new ConsumeContext(client, Deadline.never(), List.of(origins));
    }

    @Test
    void aRequestKnowsTheSpansThatItsOwnPayloadsComeFrom() {
        var delivered = new CopyOnWriteArrayList<List<TraceContext>>();
        var spans = IntStream.range(0, 4).mapToObj(i -> new TraceContext(Map.of("traceparent", "span-" + i))).toList();
        // The four payloads outgrow the cap once merged, so the batch is delivered as two requests.
        PayloadSizer<TracesData> superlinear = payload -> payload.itemCount() * payload.itemCount();
        var q = started(100, batches(4, 4, NEVER), superlinear, (context, payload) -> {
            delivered.add(context.origins());
            return DeliveryResult.accepted();
        });

        spans.forEach(span -> q.offer(from(ClientMetadata.empty(), span), traces(1)));
        flushed(q);

        assertThat(delivered).containsExactly(spans.subList(0, 2), spans.subList(2, 4));
    }

    @Test
    void theRequestsOfASplitPayloadShareItsSpan() {
        var delivered = new CopyOnWriteArrayList<List<TraceContext>>();
        var span = new TraceContext(Map.of("traceparent", "span"));
        var q = started(100, batches(1, 4, NEVER), SPANS, (context, payload) -> {
            delivered.add(context.origins());
            return DeliveryResult.accepted();
        });

        q.offer(from(ClientMetadata.empty(), span), traces(8));
        flushed(q);

        assertThat(delivered).hasSizeGreaterThan(1).containsOnly(List.of(span));
    }

    @Test
    void aPayloadAboveTheCapIsDeliveredInPartsWithinIt() {
        var q = started(batches(1, 4, NEVER));

        q.offer(ANYONE, traces(10));
        flushed(q);

        assertThat(requestSizes()).allSatisfy(size -> assertThat(size).isLessThanOrEqualTo(4));
        assertThat(next.totalItems()).isEqualTo(10);
    }

    @Test
    void aSplitPayloadThatDoesNotFitIsRefusedWhole() {
        next.gate(gate);
        var q = started(10, batches(1, 4, NEVER), SPANS, next);
        q.offer(ANYONE, traces(4));
        await().atMost(2, TimeUnit.SECONDS).until(() -> next.received().size() == 1);

        assertThat(q.offer(ANYONE, traces(7))).isInstanceOf(DeliveryResult.Rejected.class);

        assertThat(q.heldBytes()).isEqualTo(4);
    }

    @Test
    void aPayloadThatCannotBeMergedIsDeliveredAloneAndTheOthersStillArrive() {
        var q = started(batches(50, 50, NEVER));
        var undecodable = new Undecodable();

        for (var i = 0; i < 5; i++) {
            q.offer(ANYONE, i == 3 ? undecodable : traces(1));
        }
        assertThat(flushed(q).isSuccess()).isTrue();

        // Whether the bytes it carries are acceptable is the destination's decision.
        assertThat(next.received()).filteredOn(request -> request == undecodable).hasSize(1);
        assertThat(next.totalItems()).isEqualTo(5);
        assertThat(measured.lost()).isZero();
    }

    @Test
    void aMergeThatOutgrowsTheCapIsDeliveredInSmallerRequests() {
        // Merging can cost more than the sum of the parts, as rebuilding a profiles dictionary does.
        PayloadSizer<TracesData> superlinear = payload -> payload.itemCount() * payload.itemCount();
        var q = started(100, batches(8, 8, NEVER), superlinear, next);

        for (var i = 0; i < 8; i++) {
            q.offer(ANYONE, traces(1));
        }
        flushed(q);

        assertThat(requestSizes()).containsExactly(2L, 2L, 2L, 2L);
    }

    /// A received payload whose request does not decode: it answers its item count but has no batch.
    private static final class Undecodable implements Payload<TracesData> {

        @Override
        public Signal<TracesData> signal() {
            return Signal.TRACES;
        }

        @Override
        public TracesData data() {
            throw new IllegalStateException("malformed request");
        }

        @Override
        public long itemCount() {
            return 1;
        }

        @Override
        public List<Attributes> resourceAttributes() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Payload<TracesData> withData(TracesData replacement) {
            return Payload.of(replacement);
        }
    }
}
