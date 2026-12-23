package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.ANYONE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.FIVE_SECONDS;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.PROV;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.flushed;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.queue;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.stopped;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.traces;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

/// The flush barrier under concurrency and timeouts, and what a broken downstream does to the queue.
class DeliveryQueueFailureTest {

    private static DeliveryQueuePolicy policy(int consumers) {
        return new DeliveryQueuePolicy(16, consumers, OverflowPolicy.FAIL, null, null);
    }

    private static void assertTimesOut(ThrowingCallable operation) {
        assertThatThrownBy(operation).isInstanceOf(TimeoutException.class);
    }

    @Test
    void concurrentWorkersKeepLaterAdmissionsOutsideAnEarlierFlush() throws Exception {
        var first = new CompletableFuture<DeliveryResult>();
        var second = new CompletableFuture<DeliveryResult>();
        var later = new CompletableFuture<DeliveryResult>();
        var firstTwoEntered = new CountDownLatch(2);
        var laterEntered = new CountDownLatch(1);
        var calls = new AtomicInteger();
        SignalConsumer<TracesData> next = (context, payload) -> switch (calls.getAndIncrement()) {
            case 0 -> { firstTwoEntered.countDown(); yield first; }
            case 1 -> { firstTwoEntered.countDown(); yield second; }
            case 2 -> { laterEntered.countDown(); yield later; }
            default -> throw new AssertionError("unexpected delivery");
        };
        var q = queue(policy(2), next, QueueObserver.NONE);
        q.start();
        try {
            q.offer(ANYONE, traces(2));
            q.offer(ANYONE, traces(2));
            assertThat(firstTwoEntered.await(2, TimeUnit.SECONDS)).isTrue();
            var flush = new FutureTask<>(() -> flushed(q));
            var caller = Thread.startVirtualThread(flush);
            await().atMost(2, TimeUnit.SECONDS).until(() -> caller.getState() == Thread.State.TIMED_WAITING);
            q.offer(ANYONE, traces(3));
            second.complete(DeliveryResult.partial(1, "earlier rejection", PROV));
            assertThat(laterEntered.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(flush.isDone()).isFalse();

            first.complete(DeliveryResult.accepted(PROV));
            assertThat(flush.get(2, TimeUnit.SECONDS).rejectedItems()).isEqualTo(1);
            assertThat(later).isNotDone();
            later.complete(DeliveryResult.partial(2, "later rejection", PROV));
            assertThat(flushed(q).rejectedItems()).isEqualTo(2);
        } finally {
            first.complete(DeliveryResult.accepted(PROV));
            second.complete(DeliveryResult.accepted(PROV));
            later.complete(DeliveryResult.accepted(PROV));
            stopped(q);
        }
    }

    @Test
    void aFlushThatTimesOutLeavesItsLossesToTheNextOne() {
        var next = new DeliverySupport.Recording();
        var gate = new CountDownLatch(1);
        next.gate(gate);
        next.always(DeliveryResult.permanent("late failure", PROV));
        var q = queue(policy(1), next, QueueObserver.NONE);
        q.start();

        q.offer(ANYONE, traces(1));
        await().atMost(2, TimeUnit.SECONDS).until(() -> next.received().size() == 1);
        assertTimesOut(() -> q.flush(TimeBudget.of(Duration.ofMillis(10))));
        q.offer(ANYONE, traces(2));
        assertTimesOut(() -> q.flush(TimeBudget.of(Duration.ofMillis(10))));
        gate.countDown();

        var report = flushed(q);
        assertThat(report.rejectedItems()).isEqualTo(3);
        assertThat(report.failedBatches()).isEqualTo(2);
        assertThat(report.firstFailure()).isNotNull();
        stopped(q);
    }

    @Test
    void aNullDownstreamResultIsAFailedDelivery() {
        var q = queue(policy(1), (context, payload) -> CompletableFuture.completedFuture(null), QueueObserver.NONE);
        q.start();

        q.offer(ANYONE, traces(2));
        var report = flushed(q);

        assertThat(report.rejectedItems()).isEqualTo(2);
        assertThat(report.firstFailure()).hasMessageContaining("null delivery result");
        stopped(q);
    }

    @Test
    void aFatalWorkerErrorLosesWhatIsQueuedAndClosesAdmission() throws InterruptedException {
        var fatal = new AssertionError("fatal downstream failure");
        var entered = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        var lost = new AtomicLong();
        SignalConsumer<TracesData> next = (context, payload) -> {
            entered.countDown();
            release.join();
            throw fatal;
        };
        var q = queue(policy(1), next, (items, reason) -> lost.addAndGet(items));
        q.start();

        q.offer(ANYONE, traces(1));
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
        q.offer(ANYONE, traces(2));
        release.complete(null);

        var report = flushed(q);
        assertThat(report.rejectedItems()).isEqualTo(3);
        assertThat(report.failedBatches()).isEqualTo(2);
        assertThat(report.firstFailure()).isSameAs(fatal);
        assertThat(lost).hasValue(3);
        assertThat(q.heldBytes()).isZero();
        assertThat(q.offer(ANYONE, traces(1))).isInstanceOfSatisfying(DeliveryResult.Rejected.class, refusal ->
                assertThat(refusal.reason()).isEqualTo(DeliveryReason.SHUTDOWN));
        stopped(q);
    }

    @Test
    void aDeliveryThatOutlivesAShutdownTimeoutIsNotReportedLost() throws InterruptedException {
        var delivered = new CompletableFuture<DeliveryResult>();
        var received = new CountDownLatch(1);
        SignalConsumer<TracesData> next = (context, payload) -> {
            received.countDown();
            return delivered;
        };
        var q = queue(policy(1), next, QueueObserver.NONE);
        q.start();
        q.offer(ANYONE, traces(1));
        try {
            assertThat(received.await(2, TimeUnit.SECONDS)).isTrue();
            assertTimesOut(() -> q.drainAndStop(TimeBudget.of(Duration.ofMillis(20))));
        } finally {
            delivered.complete(DeliveryResult.accepted(PROV));
        }

        assertThat(flushed(q).isSuccess()).isTrue();
    }
}
