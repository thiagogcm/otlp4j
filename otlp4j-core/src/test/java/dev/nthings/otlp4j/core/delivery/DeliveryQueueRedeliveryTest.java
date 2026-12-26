package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.ANYONE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.QUEUE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.SPANS;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.flushed;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.queue;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.stopped;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.traces;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.delivery.storage.MemoryStorage;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/// Redelivery: which outcomes are retried, how long the queue waits, when it gives up, and what
/// shutdown does to a request that is waiting. Backoffs are milliseconds so the tests stay fast; jitter
/// is zero wherever a test reads the timing.
class DeliveryQueueRedeliveryTest {

    private final List<DeliveryQueue<TracesData>> started = new CopyOnWriteArrayList<>();
    private final DeliverySupport.Measured measured = new DeliverySupport.Measured();

    private static RedeliveryPolicy redelivery(long initialMillis, long maxMillis, long elapsedMillis) {
        return new RedeliveryPolicy(
                new BackoffPolicy(Duration.ofMillis(initialMillis), 1.0, 0.0, Duration.ofMillis(maxMillis)),
                Duration.ofMillis(elapsedMillis));
    }

    private DeliveryQueue<TracesData> started(
            int consumers, RedeliveryPolicy redelivery, SignalConsumer<TracesData> next) {
        return started(consumers, null, redelivery, next);
    }

    private DeliveryQueue<TracesData> started(
            int consumers, @Nullable BatchPolicy batch, RedeliveryPolicy redelivery, SignalConsumer<TracesData> next) {
        var q = new DeliveryQueue<>(
                new QueuePolicy(16, consumers, OverflowPolicy.FAIL, batch, redelivery, null), EntryLimits.NONE,
                SPANS, new MemoryStorage<>(), next, QUEUE,
                measured.metrics());
        q.start();
        started.add(q);
        return q;
    }

    @AfterEach
    void stopQueues() throws Exception {
        for (var q : started) {
            q.drainAndStop(TimeBudget.of(Duration.ofSeconds(2)));
        }
    }

    @Test
    void aRetryableFailureIsRedeliveredUntilTheDestinationRecovers() {
        var next = new DeliverySupport.Recording();
        next.byAttempt(attempt -> attempt < 4
                ? DeliveryResult.retryable("down")
                : DeliveryResult.accepted());
        var q = started(1, redelivery(5, 5, 5_000), next);

        assertThat(q.offer(ANYONE, traces(3))).isInstanceOf(DeliveryResult.Accepted.class);
        var report = flushed(q);

        assertThat(next.received()).hasSize(4);
        assertThat(next.received()).allSatisfy(p -> assertThat(p).isSameAs(next.received().getFirst()));
        assertThat(report.isSuccess()).isTrue();
        assertThat(measured.lost()).isZero();
    }

    @Test
    void aPermanentRejectionIsNotRetried() {
        var next = new DeliverySupport.Recording();
        next.always(DeliveryResult.permanent("bad request"));
        var q = started(1, redelivery(5, 5, 5_000), next);

        q.offer(ANYONE, traces(2));
        var report = flushed(q);

        assertThat(next.received()).hasSize(1);
        assertThat(report.rejectedItems()).isEqualTo(2);
        assertThat(measured.lost()).isEqualTo(2);
    }

    @Test
    void aPartialSuccessIsNeverRetried() {
        var next = new DeliverySupport.Recording();
        next.always(DeliveryResult.partial(1, "one bad span"));
        var q = started(1, redelivery(5, 5, 5_000), next);

        q.offer(ANYONE, traces(3));
        var report = flushed(q);

        assertThat(next.received()).hasSize(1);
        assertThat(report.rejectedItems()).isEqualTo(1);
        assertThat(measured.lost()).isEqualTo(1);
    }

    @Test
    void aRequestThatOutlastsTheBudgetIsLostOnceInTheReportAndTheMetrics() {
        var next = new DeliverySupport.Recording();
        next.always(DeliveryResult.retryable("still down"));
        var q = started(1, redelivery(10, 10, 120), next);

        q.offer(ANYONE, traces(4));
        var report = flushed(q);

        assertThat(next.received().size()).isBetween(3, 14);
        assertThat(report.rejectedItems()).isEqualTo(4);
        assertThat(report.failedBatches()).isEqualTo(1);
        assertThat(measured.lost()).isEqualTo(4);
    }

    @Test
    void aRetryAfterHintLongerThanTheBackoffIsHonoured() {
        var next = new DeliverySupport.Recording();
        next.byAttempt(attempt -> attempt == 1
                ? DeliveryResult.throttled(Duration.ofMillis(250), "slow down")
                : DeliveryResult.accepted());
        var q = started(1, redelivery(1, 1, 5_000), next);

        q.offer(ANYONE, traces(1));
        flushed(q);

        var times = next.attemptTimes();
        assertThat(times).hasSize(2);
        assertThat(Duration.ofNanos(times.get(1) - times.get(0))).isGreaterThanOrEqualTo(Duration.ofMillis(245));
    }

    @Test
    void aHintThatWouldPassTheBudgetGivesUpAtOnceInsteadOfSleepingThroughIt() {
        var next = new DeliverySupport.Recording();
        next.always(DeliveryResult.throttled(Duration.ofHours(1), "come back tomorrow"));
        var q = started(1, redelivery(1, 1, 300), next);

        q.offer(ANYONE, traces(2));
        var begun = System.nanoTime();
        var report = flushed(q);

        assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(Duration.ofSeconds(2));
        assertThat(next.received()).hasSize(1);
        assertThat(report.rejectedItems()).isEqualTo(2);
        assertThat(measured.lost()).isEqualTo(2);
    }

    @Test
    void theWaitGrowsByTheMultiplierAndIsCappedAtTheMaximum() {
        var next = new DeliverySupport.Recording();
        next.always(DeliveryResult.retryable("down"));
        var policy = new RedeliveryPolicy(
                new BackoffPolicy(Duration.ofMillis(40), 2.0, 0.0, Duration.ofMillis(80)), Duration.ofMillis(400));
        var q = started(1, policy, next);

        q.offer(ANYONE, traces(1));
        flushed(q);

        // Waits of 40, 80, 80, ...: the third wait is capped rather than 160.
        var times = next.attemptTimes();
        assertThat(times.size()).isGreaterThanOrEqualTo(4);
        assertThat(Duration.ofNanos(times.get(1) - times.get(0))).isBetween(Duration.ofMillis(35), Duration.ofMillis(75));
        assertThat(Duration.ofNanos(times.get(3) - times.get(2))).isBetween(Duration.ofMillis(75), Duration.ofMillis(150));
    }

    @Test
    void jitterNeverPushesAWaitBeyondTheCap() {
        var next = new DeliverySupport.Recording();
        next.always(DeliveryResult.retryable("down"));
        var policy = new RedeliveryPolicy(
                new BackoffPolicy(Duration.ofMillis(20), 1.0, 1.0, Duration.ofMillis(20)), Duration.ofMillis(400));
        var q = started(1, policy, next);

        q.offer(ANYONE, traces(1));
        flushed(q);

        var times = next.attemptTimes();
        assertThat(times.size()).isGreaterThan(3);
        for (var i = 1; i < times.size(); i++) {
            assertThat(Duration.ofNanos(times.get(i) - times.get(i - 1))).isLessThan(Duration.ofMillis(120));
        }
    }

    @Test
    void aRetryingRequestCountsAsAConsumerSoADestinationThatIsDownGetsNoMoreRequests() {
        var order = new CopyOnWriteArrayList<Long>();
        var failuresLeft = new AtomicInteger(2);
        SignalConsumer<TracesData> next = (context, payload) -> {
            order.add(payload.itemCount());
            var failing = payload.itemCount() == 1 && failuresLeft.getAndDecrement() > 0;
            return failing ? DeliveryResult.retryable("down") : DeliveryResult.accepted();
        };
        var q = started(1, redelivery(20, 20, 5_000), next);

        q.offer(ANYONE, traces(1));
        q.offer(ANYONE, traces(2));
        flushed(q);

        // With one consumer the second request waits behind the first request's whole redelivery.
        assertThat(order).containsExactly(1L, 1L, 1L, 2L);
    }

    @Test
    void aDestinationThatRefusesOneTenantStillGetsTheTelemetryOfTheOthers() {
        var attempts = new ConcurrentHashMap<String, AtomicInteger>();
        SignalConsumer<TracesData> next = (context, payload) -> {
            var tenant = context.metadata().header("x-tenant").getFirst();
            attempts.computeIfAbsent(tenant, _ -> new AtomicInteger()).incrementAndGet();
            return tenant.equals("limited") ? DeliveryResult.retryable("over its limit") : DeliveryResult.accepted();
        };
        var byTenant = new BatchPolicy(1, 1, Duration.ofSeconds(1), Set.of("x-tenant"));
        // A wait far longer than the test, during which the tenant has more requests than there are consumers.
        var q = started(2, byTenant, redelivery(60_000, 60_000, 600_000), next);

        for (var i = 0; i < 5; i++) {
            q.offer(from("limited"), traces(1));
        }
        await().atMost(2, TimeUnit.SECONDS).untilAsserted(() -> assertThat(attempts.get("limited")).hasValue(2));
        for (var i = 0; i < 5; i++) {
            q.offer(from("healthy"), traces(1));
        }

        await().atMost(2, TimeUnit.SECONDS).untilAsserted(() -> assertThat(attempts.get("healthy")).hasValue(5));
        assertThat(attempts.get("limited")).hasValue(2);
        assertThat(q.heldBytes()).isEqualTo(5);
    }

    private static ConsumeContext from(String tenant) {
        return ConsumeContext.of(new ClientMetadata(Map.of("x-tenant", List.of(tenant))), Deadline.never());
    }

    @Test
    void aFlushWaitsForARetryingRequestUpToItsDeadline() {
        var healthy = new java.util.concurrent.atomic.AtomicBoolean();
        var attempts = new AtomicInteger();
        SignalConsumer<TracesData> next = (context, payload) -> {
            attempts.incrementAndGet();
            return healthy.get() ? DeliveryResult.accepted() : DeliveryResult.retryable("down");
        };
        var q = started(1, redelivery(10, 10, 60_000), next);

        q.offer(ANYONE, traces(1));
        assertThatThrownBy(() -> q.flush(TimeBudget.of(Duration.ofMillis(150))))
                .isInstanceOf(TimeoutException.class);
        assertThat(attempts.get()).isGreaterThan(2);

        healthy.set(true);
        var report = flushed(q);
        assertThat(report.isSuccess()).isTrue();
        assertThat(measured.lost()).isZero();
    }

    @Test
    void shutdownGivesTheWaitingRequestAndEachQueuedRequestOneAttemptEach() {
        var attemptsByItems = new java.util.concurrent.ConcurrentHashMap<Long, AtomicInteger>();
        SignalConsumer<TracesData> next = (context, payload) -> {
            attemptsByItems.computeIfAbsent(payload.itemCount(), k -> new AtomicInteger()).incrementAndGet();
            return DeliveryResult.retryable("down");
        };
        // A wait far longer than the test: only shutdown can end it.
        var q = started(1, redelivery(60_000, 60_000, 600_000), next);

        q.offer(ANYONE, traces(1));
        await().atMost(2, TimeUnit.SECONDS).until(() -> attemptsByItems.containsKey(1L));
        q.offer(ANYONE, traces(2));
        q.offer(ANYONE, traces(3));
        var begun = System.nanoTime();
        var report = stopped(q);

        assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(Duration.ofSeconds(3));
        assertThat(attemptsByItems.get(1L)).hasValue(2);
        assertThat(attemptsByItems.get(2L)).hasValue(1);
        assertThat(attemptsByItems.get(3L)).hasValue(1);
        assertThat(report.rejectedItems()).isEqualTo(6);
        assertThat(report.failedBatches()).isEqualTo(3);
        assertThat(measured.lost()).isEqualTo(6);
    }

    @Test
    void shutdownFinishesWithinItsBudgetEvenWhenTheDestinationNeverAnswers() throws Exception {
        var entered = new CountDownLatch(1);
        var never = new CompletableFuture<DeliveryResult>();
        SignalConsumer<TracesData> next = (context, payload) -> {
            entered.countDown();
            return never.join();
        };
        var q = started(1, redelivery(10, 10, 600_000), next);

        q.offer(ANYONE, traces(1));
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        q.offer(ANYONE, traces(2));
        q.offer(ANYONE, traces(4));
        var begun = System.nanoTime();
        try {
            assertThatThrownBy(() -> q.drainAndStop(TimeBudget.of(Duration.ofMillis(200))))
                    .isInstanceOf(TimeoutException.class);
            assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(Duration.ofSeconds(3));
            // The two requests no worker will ever take are lost, and said to be.
            assertThat(measured.lost()).isEqualTo(6);
        } finally {
            never.complete(DeliveryResult.accepted());
        }
    }

    @Test
    void aDeliveryThatOutlastsTheShutdownIsInterruptedAndCountedAsLost() throws Exception {
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        SignalConsumer<TracesData> next = (context, payload) -> {
            entered.countDown();
            try {
                new CountDownLatch(1).await();
                return DeliveryResult.accepted();
            } catch (InterruptedException abandoned) {
                interrupted.countDown();
                throw abandoned;
            }
        };
        var q = started(1, redelivery(10, 10, 600_000), next);

        q.offer(ANYONE, traces(3));
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThatThrownBy(() -> q.drainAndStop(TimeBudget.of(Duration.ofMillis(50))))
                .isInstanceOf(TimeoutException.class);

        assertThat(interrupted.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(flushed(q).isSuccess()).isFalse();
        assertThat(measured.lost()).isEqualTo(3);
    }

    @Test
    void aRequestThatRanIntoAnErrorIsDeliveredAgain() {
        var next = new DeliverySupport.Recording();
        next.byAttempt(attempt -> {
            if (attempt == 1) {
                throw new OutOfMemoryError("Java heap space");
            }
            return DeliveryResult.accepted();
        });
        var q = started(1, redelivery(5, 5, 5_000), next);

        q.offer(ANYONE, traces(3));

        assertThat(flushed(q).isSuccess()).isTrue();
        assertThat(next.received()).hasSize(2);
        assertThat(measured.lost()).isZero();
    }

    @Test
    void payloadsForWhichThereWasNoMemoryToMergeThemAreDeliveredLater() {
        var next = new DeliverySupport.Recording();
        var merges = new AtomicInteger();
        var q = new DeliveryQueue<TracesData>(
                new QueuePolicy(16, 1, OverflowPolicy.FAIL,
                        new BatchPolicy(3, 8, Duration.ofMinutes(1), Set.of()), redelivery(5, 5, 5_000), null), EntryLimits.NONE,
                payload -> {
                    if (payload.itemCount() == 3 && merges.incrementAndGet() == 1) {
                        throw new OutOfMemoryError("Java heap space");
                    }
                    return payload.itemCount();
                },
                new MemoryStorage<>(), next, QUEUE, measured.metrics());
        q.start();
        started.add(q);

        q.offer(ANYONE, traces(1));
        q.offer(ANYONE, traces(2));

        assertThat(flushed(q).isSuccess()).isTrue();
        assertThat(merges).hasValue(2);
        assertThat(next.received()).extracting(Payload::itemCount).containsExactly(3L);
        assertThat(measured.lost()).isZero();
        assertThat(q.heldBytes()).isZero();
    }

    @Test
    void withoutARedeliveryPolicyARequestGetsOneAttempt() {
        var next = new DeliverySupport.Recording();
        next.always(DeliveryResult.retryable("down"));
        var q = queue(new QueuePolicy(4, 1, OverflowPolicy.FAIL, null, null, null), next, new DeliverySupport.Measured());
        q.start();
        started.add(q);

        q.offer(ANYONE, traces(1));
        var report = flushed(q);

        assertThat(next.received()).hasSize(1);
        assertThat(report.rejectedItems()).isEqualTo(1);
    }

    @Test
    void theHeldBytesCoverPayloadsWaitingBeingDeliveredAndBeingRedelivered() {
        var next = new DeliverySupport.Recording();
        next.always(DeliveryResult.retryable("down"));
        var q = started(1, redelivery(60_000, 60_000, 600_000), next);

        q.offer(ANYONE, traces(1));
        q.offer(ANYONE, traces(2));
        await().atMost(2, TimeUnit.SECONDS).until(() -> next.received().size() == 1);

        assertThat(q.heldBytes()).isEqualTo(3);
    }

    @Test
    void anOutageLongerThanAnyOneAttemptDoesNotDuplicateTheDelivery() {
        var accepted = new AtomicInteger();
        var deadUntil = System.nanoTime() + Duration.ofMillis(200).toNanos();
        SignalConsumer<TracesData> next = (ConsumeContext context, Payload<TracesData> payload) -> {
            if (System.nanoTime() < deadUntil) {
                return DeliveryResult.retryable("outage");
            }
            accepted.incrementAndGet();
            return DeliveryResult.accepted();
        };
        var q = started(2, redelivery(10, 20, 5_000), next);

        for (var i = 0; i < 5; i++) {
            q.offer(ANYONE, traces(1));
        }
        var report = flushed(q);

        assertThat(report.isSuccess()).isTrue();
        assertThat(accepted).hasValue(5);
    }
}
