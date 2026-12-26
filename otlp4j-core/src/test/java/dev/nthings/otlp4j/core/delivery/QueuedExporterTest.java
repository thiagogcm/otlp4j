package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.CTX;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.FIVE_SECONDS;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.QUEUE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.SPAN_COUNTS;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.traces;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

class QueuedExporterTest {

    private static final RedeliveryPolicy FAST = new RedeliveryPolicy(
            new BackoffPolicy(Duration.ofMillis(5), 1.0, 0.0, Duration.ofMillis(5)), Duration.ofSeconds(5));

    /// A delegate exporter that records its lifecycle and every delivery, with programmable answers.
    private static final class Fake implements Exporter<TracesData> {
        final List<String> events = new CopyOnWriteArrayList<>();
        final List<ConsumeContext> contexts = new CopyOnWriteArrayList<>();
        final List<Payload<TracesData>> received = new CopyOnWriteArrayList<>();
        volatile Function<Integer, DeliveryResult> answer =
                attempt -> DeliveryResult.accepted();
        volatile FlushReport flushReport = FlushReport.empty();
        volatile Duration shutdownBudget;

        @Override
        public DeliveryResult consume(ConsumeContext context, Payload<TracesData> data) throws InterruptedException {
            events.add("consume");
            contexts.add(context);
            received.add(data);
            return answer.apply(received.size());
        }

        @Override
        public void start() {
            events.add("start");
        }

        @Override
        public FlushReport flush(TimeBudget budget) {
            events.add("flush");
            return flushReport;
        }

        @Override
        public void shutdown(TimeBudget budget) {
            events.add("shutdown");
            shutdownBudget = budget.remaining();
        }
    }

    private static QueuedExporter<TracesData> queued(
            Fake delegate, QueuePolicy policy, DeliverySupport.Measured measured) {
        return new QueuedExporter<>(
                delegate, ComponentContext.of(QUEUE.exporter()).withMetrics(measured), Signal.TRACES, policy, SPAN_COUNTS);
    }

    /// A capacity for `payloads` payloads that have `spans` spans together.
    private static QueuePolicy policy(int payloads, int spans, int consumers) {
        return new QueuePolicy(EntryLimits.inMemory().charge(spans, payloads), consumers, OverflowPolicy.FAIL, null, FAST, null);
    }

    @Test
    void acknowledgesOnEnqueueAndDeliversWithTheRequestsMetadataButNotItsLifetime() throws Exception {
        var delegate = new Fake();
        var q = queued(delegate, policy(8, 8, 1), new DeliverySupport.Measured());
        q.start();
        var metadata = new ClientMetadata(Map.of("x-tenant", List.of("a")));
        var expiring = ConsumeContext.of(metadata, Deadline.after(Duration.ofSeconds(30), Clock.systemUTC()));

        assertThat(q.consume(expiring, traces(2))).isInstanceOf(DeliveryResult.Accepted.class);
        q.flush(TimeBudget.of(FIVE_SECONDS));

        assertThat(delegate.contexts).singleElement().satisfies(delivered -> {
            assertThat(delivered.metadata()).isEqualTo(metadata);
            assertThat(delivered.deadline()).isEqualTo(Deadline.never());
        });
        q.shutdown(TimeBudget.of(FIVE_SECONDS));
    }

    @Test
    void anAcknowledgedPayloadSurvivesAnOutageAndIsDeliveredOnce() throws Exception {
        var delegate = new Fake();
        delegate.answer = attempt -> attempt < 6
                ? DeliveryResult.retryable("outage")
                : DeliveryResult.accepted();
        var measured = new DeliverySupport.Measured();
        var q = queued(delegate, policy(8, 8, 1), measured);
        q.start();

        assertThat(q.consume(CTX, traces(3))).isInstanceOf(DeliveryResult.Accepted.class);
        var report = q.flush(TimeBudget.of(FIVE_SECONDS));

        assertThat(report.isSuccess()).isTrue();
        assertThat(delegate.received).hasSize(6);
        assertThat(measured.lost()).isZero();
        q.shutdown(TimeBudget.of(FIVE_SECONDS));
    }

    @Test
    void aQueueInMemoryHoldsWhatTheCodecEncodedInPlaceOfThePayload() throws Exception {
        var delegate = new Fake();
        var q = queued(delegate, policy(8, 8, 1), new DeliverySupport.Measured());
        q.start();
        var payload = traces(3);

        q.consume(CTX, payload);
        q.shutdown(TimeBudget.of(FIVE_SECONDS));

        assertThat(delegate.received).singleElement().satisfies(delivered -> {
            assertThat(delivered).isNotSameAs(payload);
            assertThat(delivered.data()).isEqualTo(payload.data()).isNotSameAs(payload.data());
        });
    }

    @Test
    void startsTheDelegateBeforeTheQueueDeliversAndRegistersItsSize() throws Exception {
        var delegate = new Fake();
        var measured = new DeliverySupport.Measured();
        var q = queued(delegate, policy(8, 8, 1), measured);
        q.consume(CTX, traces(1));
        assertThat(delegate.events).doesNotContain("consume");

        q.start();
        q.flush(TimeBudget.of(FIVE_SECONDS));

        assertThat(delegate.events).containsExactly("start", "consume", "flush");
        assertThat(measured.heldBytes().getAsLong()).isZero();
        q.shutdown(TimeBudget.of(FIVE_SECONDS));
    }

    @Test
    void aFullQueueRefusesTheCallerAndLeavesNoTraceInTheFlushReport() throws Exception {
        var delegate = new Fake();
        var release = new CompletableFuture<DeliveryResult>();
        delegate.answer = attempt -> release.join();
        var measured = new DeliverySupport.Measured();
        var q = queued(delegate, policy(2, 6, 1), measured);
        q.start();

        q.consume(CTX, traces(1));
        await().atMost(2, TimeUnit.SECONDS).until(() -> delegate.received.size() == 1);
        q.consume(CTX, traces(1));
        var refusal = q.consume(CTX, traces(5));

        assertThat(refusal).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
            assertThat(rejected.retryAfter()).isNotNull();
            assertThat(rejected.disposition().name()).isEqualTo("RETRYABLE");
        });
        assertThat(measured.refused()).isEqualTo(5);
        assertThat(measured.lost()).isZero();
        assertThat(measured.heldBytes().getAsLong()).isEqualTo(2 + 2 * EntryLimits.ENTRY_BYTES);

        release.complete(DeliveryResult.accepted());
        assertThat(q.flush(TimeBudget.of(FIVE_SECONDS)).isSuccess()).isTrue();
        q.shutdown(TimeBudget.of(FIVE_SECONDS));
    }

    @Test
    void aCancelledOrExpiredRequestIsNotQueued() throws Exception {
        var delegate = new Fake();
        var q = queued(delegate, policy(8, 8, 1), new DeliverySupport.Measured());
        q.start();
        var expired = ConsumeContext.of(
                ClientMetadata.empty(), Deadline.after(Duration.ZERO, Clock.systemUTC()));

        assertThat(q.consume(expired, traces(1))).isInstanceOf(DeliveryResult.Rejected.class);
        q.flush(TimeBudget.of(FIVE_SECONDS));
        assertThat(delegate.received).isEmpty();
        q.shutdown(TimeBudget.of(FIVE_SECONDS));
    }

    @Test
    void flushCombinesTheQueueReportWithTheDelegatesReport() throws Exception {
        var delegate = new Fake();
        delegate.flushReport = new FlushReport(0, 7, 1, null);
        delegate.answer = attempt -> DeliveryResult.partial(2, "two bad");
        var q = queued(delegate, policy(8, 8, 1), new DeliverySupport.Measured());
        q.start();

        q.consume(CTX, traces(5));
        var report = q.flush(TimeBudget.of(FIVE_SECONDS));

        assertThat(report.rejectedItems()).isEqualTo(2);
        assertThat(report.droppedItems()).isEqualTo(7);
        assertThat(report.failedBatches()).isEqualTo(1);
        q.shutdown(TimeBudget.of(FIVE_SECONDS));
    }

    @Test
    void shutdownDrainsThenReleasesTheDelegateAndClosesTheSizeRegistration() throws Exception {
        var delegate = new Fake();
        var measured = new DeliverySupport.Measured();
        var q = queued(delegate, policy(8, 8, 1), measured);
        q.start();
        q.consume(CTX, traces(1));

        q.shutdown(TimeBudget.of(FIVE_SECONDS));

        assertThat(delegate.events).containsExactly("start", "consume", "shutdown");
        assertThat(delegate.shutdownBudget).isLessThanOrEqualTo(FIVE_SECONDS);
        assertThat(measured.heldBytes()).isNull();
        // Idempotent: a second shutdown returns the first outcome without touching the delegate again.
        q.shutdown(TimeBudget.of(FIVE_SECONDS));
        assertThat(delegate.events.stream().filter("shutdown"::equals)).hasSize(1);
    }

    @Test
    void shutdownWithADeadDestinationFinishesWithinItsBudgetReleasesTheDelegateAndSurfacesTheLoss() throws Exception {
        var delegate = new Fake();
        var never = new CompletableFuture<DeliveryResult>();
        delegate.answer = attempt -> never.join();
        var measured = new DeliverySupport.Measured();
        var q = queued(delegate, policy(8, 8, 1), measured);
        q.start();
        q.consume(CTX, traces(1));
        q.consume(CTX, traces(2));
        await().atMost(2, TimeUnit.SECONDS).until(() -> delegate.received.size() == 1);

        var begun = System.nanoTime();
        try {
            assertThatThrownBy(() -> q.shutdown(TimeBudget.of(Duration.ofMillis(200))))
                    .isInstanceOf(TimeoutException.class);
            assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(Duration.ofSeconds(3));
            assertThat(delegate.events).endsWith("shutdown");
            assertThat(delegate.shutdownBudget).isLessThanOrEqualTo(Duration.ofMillis(200));
            assertThat(measured.lost()).isEqualTo(2);
        } finally {
            never.complete(DeliveryResult.accepted());
        }
    }

    @Test
    void shutdownSurfacesAcknowledgedDataThatCouldNotBeDelivered() throws Exception {
        var delegate = new Fake();
        delegate.answer = attempt -> DeliveryResult.permanent("rejected");
        var measured = new DeliverySupport.Measured();
        var q = queued(delegate, policy(8, 8, 1), measured);
        q.start();
        q.consume(CTX, traces(2));

        assertThatThrownBy(() -> q.shutdown(TimeBudget.of(FIVE_SECONDS)))
                .hasMessageContaining("rejected");
        assertThat(delegate.events).endsWith("shutdown");
        assertThat(measured.lost()).isEqualTo(2);
    }

    @Test
    void aDestinationThatNeverAnswersDoesNotStallAnotherDestinationsQueue() throws Exception {
        var dead = new Fake();
        var never = new CompletableFuture<DeliveryResult>();
        dead.answer = attempt -> never.join();
        var healthy = new Fake();
        var a = queued(dead, policy(64, 64, 2), new DeliverySupport.Measured());
        var b = queued(healthy, policy(64, 64, 2), new DeliverySupport.Measured());
        a.start();
        b.start();
        var allDelivered = new CountDownLatch(20);
        healthy.answer = attempt -> {
            allDelivered.countDown();
            return DeliveryResult.accepted();
        };

        try {
            for (var i = 0; i < 20; i++) {
                // The same payload goes to both, as a fan-out does: both are acknowledged.
                var payload = traces(1);
                assertThat(a.consume(CTX, payload)).isInstanceOf(DeliveryResult.Accepted.class);
                assertThat(b.consume(CTX, payload)).isInstanceOf(DeliveryResult.Accepted.class);
            }
            assertThat(allDelivered.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(healthy.received).hasSize(20);
        } finally {
            never.complete(DeliveryResult.accepted());
            a.shutdown(TimeBudget.of(FIVE_SECONDS));
            b.shutdown(TimeBudget.of(FIVE_SECONDS));
        }
    }
}
