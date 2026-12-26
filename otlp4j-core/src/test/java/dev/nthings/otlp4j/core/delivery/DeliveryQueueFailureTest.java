package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.ANYONE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.flushed;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.queue;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.stopped;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.traces;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

/// The flush barrier under concurrency and timeouts, and what a broken downstream does to the queue.
class DeliveryQueueFailureTest {

    private static QueuePolicy policy(int consumers) {
        return new QueuePolicy(16, consumers, OverflowPolicy.FAIL, null, null, null);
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
            case 0 -> { firstTwoEntered.countDown(); yield first.join(); }
            case 1 -> { firstTwoEntered.countDown(); yield second.join(); }
            case 2 -> { laterEntered.countDown(); yield later.join(); }
            default -> throw new AssertionError("unexpected delivery");
        };
        var q = queue(policy(2), next, new DeliverySupport.Measured());
        q.start();
        try {
            q.offer(ANYONE, traces(2));
            q.offer(ANYONE, traces(2));
            assertThat(firstTwoEntered.await(2, TimeUnit.SECONDS)).isTrue();
            var flush = new FutureTask<>(() -> flushed(q));
            var caller = Thread.startVirtualThread(flush);
            await().atMost(2, TimeUnit.SECONDS).until(() -> caller.getState() == Thread.State.TIMED_WAITING);
            q.offer(ANYONE, traces(3));
            second.complete(DeliveryResult.partial(1, "earlier rejection"));
            assertThat(laterEntered.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(flush.isDone()).isFalse();

            first.complete(DeliveryResult.accepted());
            assertThat(flush.get(2, TimeUnit.SECONDS).rejectedItems()).isEqualTo(1);
            assertThat(later).isNotDone();
            later.complete(DeliveryResult.partial(2, "later rejection"));
            assertThat(flushed(q).rejectedItems()).isEqualTo(2);
        } finally {
            first.complete(DeliveryResult.accepted());
            second.complete(DeliveryResult.accepted());
            later.complete(DeliveryResult.accepted());
            stopped(q);
        }
    }

    @Test
    void aFlushThatTimesOutLeavesItsLossesToTheNextOne() {
        var next = new DeliverySupport.Recording();
        var gate = new CountDownLatch(1);
        next.gate(gate);
        next.always(DeliveryResult.permanent("late failure"));
        var q = queue(policy(1), next, new DeliverySupport.Measured());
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
        var q = queue(policy(1), (context, payload) -> null, new DeliverySupport.Measured());
        q.start();

        q.offer(ANYONE, traces(2));
        var report = flushed(q);

        assertThat(report.rejectedItems()).isEqualTo(2);
        stopped(q);
    }

    @Test
    void anErrorOfTheDestinationCostsItsRequestAndNotTheQueue() {
        var error = new OutOfMemoryError("Java heap space");
        var measured = new DeliverySupport.Measured();
        var delivered = new AtomicInteger();
        SignalConsumer<TracesData> next = (_, payload) -> {
            if (payload.itemCount() == 2) {
                throw error;
            }
            delivered.addAndGet((int) payload.itemCount());
            return DeliveryResult.accepted();
        };
        var q = queue(policy(1), next, measured);
        q.start();

        q.offer(ANYONE, traces(2));
        q.offer(ANYONE, traces(1));
        var report = flushed(q);

        assertThat(report.rejectedItems()).isEqualTo(2);
        assertThat(report.firstFailure()).isSameAs(error);
        assertThat(measured.lost()).isEqualTo(2);
        assertThat(q.offer(ANYONE, traces(3))).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(flushed(q).isSuccess()).isTrue();
        assertThat(delivered).hasValue(4);
        stopped(q);
    }

    @Test
    void anInterruptionThatTheDestinationCausedCostsItsRequestAndNotTheQueue() {
        var interruption = new InterruptedException("the destination's own");
        var delivered = new AtomicInteger();
        SignalConsumer<TracesData> next = (_, payload) -> {
            if (payload.itemCount() == 2) {
                throw interruption;
            }
            delivered.addAndGet((int) payload.itemCount());
            return DeliveryResult.accepted();
        };
        var q = queue(policy(1), next, new DeliverySupport.Measured());
        q.offer(ANYONE, traces(2));
        q.offer(ANYONE, traces(1));

        q.start();

        var report = flushed(q);
        assertThat(report.rejectedItems()).isEqualTo(2);
        assertThat(report.firstFailure()).isSameAs(interruption);
        assertThat(delivered).hasValue(1);
        q.offer(ANYONE, traces(3));
        assertThat(flushed(q).isSuccess()).isTrue();
        assertThat(delivered).hasValue(4);
        stopped(q);
    }

    @Test
    void aDeliveryThatOutlivesAShutdownTimeoutIsNotReportedLost() throws InterruptedException {
        var delivered = new CompletableFuture<DeliveryResult>();
        var received = new CountDownLatch(1);
        SignalConsumer<TracesData> next = (context, payload) -> {
            received.countDown();
            return delivered.join();
        };
        var q = queue(policy(1), next, new DeliverySupport.Measured());
        q.start();
        q.offer(ANYONE, traces(1));
        try {
            assertThat(received.await(2, TimeUnit.SECONDS)).isTrue();
            assertTimesOut(() -> q.drainAndStop(TimeBudget.of(Duration.ofMillis(20))));
        } finally {
            delivered.complete(DeliveryResult.accepted());
        }

        assertThat(flushed(q).isSuccess()).isTrue();
    }
}
