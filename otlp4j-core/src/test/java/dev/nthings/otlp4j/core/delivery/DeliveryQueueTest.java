package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.ANYONE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.QUEUE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.flushed;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.queue;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.stopped;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.traces;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.delivery.storage.MemoryStorage;
import dev.nthings.otlp4j.core.delivery.storage.PayloadSizer;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.TracesData;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/// Admission, overflow and loss accounting. Batching is off, so one payload is one delivery, and a span
/// weighs one byte, so every capacity reads in spans.
class DeliveryQueueTest {

    private final DeliverySupport.Recording next = new DeliverySupport.Recording();
    private final DeliverySupport.Measured measured = new DeliverySupport.Measured();
    private final CountDownLatch gate = new CountDownLatch(1);
    private final List<DeliveryQueue<TracesData>> started = new CopyOnWriteArrayList<>();

    @AfterEach
    void stopQueues() {
        gate.countDown();
        started.forEach(DeliverySupport::stopped);
    }

    private DeliveryQueue<TracesData> started(long capacity, OverflowPolicy overflow) {
        return started(queue(
                new QueuePolicy(capacity, 1, overflow, null, null, null), next, measured));
    }

    private DeliveryQueue<TracesData> started(DeliveryQueue<TracesData> q) {
        q.start();
        started.add(q);
        return q;
    }

    /// Returns once the only worker is stuck delivering a payload of `spans` spans, until the gate opens.
    private void occupyWorker(DeliveryQueue<TracesData> q, int spans) {
        next.gate(gate);
        assertThat(q.offer(ANYONE, traces(spans))).isInstanceOf(DeliveryResult.Accepted.class);
        await().atMost(2, TimeUnit.SECONDS).until(() -> next.received().size() == 1);
    }

    @Test
    void anAcknowledgedPayloadThatFailsIsReportedOnceAndDoesNotStopTheNext() {
        var q = started(8, OverflowPolicy.FAIL);

        next.always(DeliveryResult.permanent("downstream down"));
        assertThat(q.offer(ANYONE, traces(3))).isInstanceOf(DeliveryResult.Accepted.class);
        var wholeFailure = flushed(q);
        assertThat(wholeFailure.rejectedItems()).isEqualTo(3);
        assertThat(wholeFailure.failedBatches()).isEqualTo(1);
        assertThat(measured.lost()).isEqualTo(3);

        next.always(DeliveryResult.partial(2, "two bad"));
        assertThat(q.offer(ANYONE, traces(5))).isInstanceOf(DeliveryResult.Accepted.class);
        var partialFailure = flushed(q);
        assertThat(partialFailure.rejectedItems()).isEqualTo(2);
        assertThat(partialFailure.failedBatches()).isZero();
        assertThat(measured.lost()).isEqualTo(5);

        next.always(DeliveryResult.partial(0, "warning only"));
        assertThat(q.offer(ANYONE, traces(4))).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(flushed(q).isSuccess()).isTrue();
        assertThat(measured.lost()).isEqualTo(5);
    }

    @ParameterizedTest
    @EnumSource(OverflowPolicy.class)
    void eachOverflowPolicyReturnsItsResultAndAccountsForItsLosses(OverflowPolicy overflow) {
        var q = started(3, overflow);
        occupyWorker(q, 1);
        assertThat(q.offer(ANYONE, traces(2))).isInstanceOf(DeliveryResult.Accepted.class);

        var overflowing = q.offer(ANYONE, traces(1));
        gate.countDown();
        var report = flushed(q);

        switch (overflow) {
            case FAIL -> {
                // The sender was told and retries. Counting the refusal would report a loss for data it
                // delivers on the retry.
                assertThat(overflowing).isInstanceOfSatisfying(DeliveryResult.Rejected.class, refusal -> {
                    assertThat(refusal.disposition()).isEqualTo(Disposition.RETRYABLE);
                    assertThat(refusal.retryAfter()).isNotNull();
                });
                assertThat(report.isSuccess()).isTrue();
                assertThat(measured.lost()).isZero();
                assertThat(next.totalItems()).isEqualTo(3);
            }
            case DROP_NEWEST -> {
                assertThat(overflowing).isInstanceOf(DeliveryResult.Accepted.class);
                assertThat(report.droppedItems()).isEqualTo(1);
                assertThat(measured.lost()).isEqualTo(1);
                assertThat(next.totalItems()).isEqualTo(3);
            }
            case DROP_OLDEST -> {
                assertThat(overflowing).isInstanceOf(DeliveryResult.Accepted.class);
                assertThat(report.droppedItems()).isEqualTo(2);
                assertThat(measured.lost()).isEqualTo(2);
                assertThat(next.totalItems()).isEqualTo(2);
            }
        }
    }

    @Test
    void dropOldestEvictsNoMoreThanTheArrivingPayloadNeeds() {
        var q = started(7, OverflowPolicy.DROP_OLDEST);
        occupyWorker(q, 1);
        q.offer(ANYONE, traces(1));
        q.offer(ANYONE, traces(2));
        q.offer(ANYONE, traces(3));

        q.offer(ANYONE, traces(2));
        gate.countDown();

        assertThat(flushed(q).droppedItems()).isEqualTo(3);
        assertThat(next.received()).extracting(Payload::itemCount).containsExactly(1L, 3L, 2L);
    }

    @Test
    void dropOldestDiscardsTheArrivingPayloadWhenDeliveriesInProgressLeaveNoRoomForIt() {
        var q = started(5, OverflowPolicy.DROP_OLDEST);
        occupyWorker(q, 3);
        q.offer(ANYONE, traces(1));

        // Evicting the waiting span would lose it without making room for four.
        assertThat(q.offer(ANYONE, traces(4))).isInstanceOf(DeliveryResult.Accepted.class);
        gate.countDown();

        assertThat(flushed(q).droppedItems()).isEqualTo(4);
        assertThat(next.received()).extracting(Payload::itemCount).containsExactly(3L, 1L);
    }

    @ParameterizedTest
    @EnumSource(OverflowPolicy.class)
    void aPayloadLargerThanTheWholeCapacityIsRefusedForGood(OverflowPolicy overflow) {
        var q = started(3, overflow);

        assertThat(q.offer(ANYONE, traces(4))).isInstanceOfSatisfying(DeliveryResult.Rejected.class, refusal ->
                assertThat(refusal.disposition()).isEqualTo(Disposition.PERMANENT));

        assertThat(flushed(q).isSuccess()).isTrue();
        assertThat(measured.lost()).isZero();
        assertThat(next.received()).isEmpty();
    }

    @Test
    void theCapacityCoversAPayloadUntilItsDeliveryIsSettled() {
        var q = started(3, OverflowPolicy.FAIL);
        occupyWorker(q, 3);

        assertThat(q.heldBytes()).isEqualTo(3);
        assertThat(q.offer(ANYONE, traces(1))).isInstanceOf(DeliveryResult.Rejected.class);
        gate.countDown();
        flushed(q);

        assertThat(q.heldBytes()).isZero();
        assertThat(q.offer(ANYONE, traces(3))).isInstanceOf(DeliveryResult.Accepted.class);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, -1})
    void aPayloadTheSizerCannotWeighIsRefusedForGood(long weight) {
        PayloadSizer<TracesData> unable = payload -> weight;
        var q = started(new DeliveryQueue<>(
                new QueuePolicy(8, 1, OverflowPolicy.FAIL, null, null, null), EntryLimits.NONE,
                unable, new MemoryStorage<>(), next, QUEUE, new DeliverySupport.Measured().metrics()));

        // Admitting it would hold telemetry the capacity never sees.
        assertThat(q.offer(ANYONE, traces(2))).isInstanceOfSatisfying(DeliveryResult.Rejected.class, refusal ->
                assertThat(refusal.disposition()).isEqualTo(Disposition.PERMANENT));
    }

    @Test
    void anEmptyPayloadIsAcknowledgedWithoutADelivery() {
        var q = started(1, OverflowPolicy.FAIL);

        assertThat(q.offer(ANYONE, traces(0))).isInstanceOf(DeliveryResult.Accepted.class);

        assertThat(flushed(q).isSuccess()).isTrue();
        assertThat(next.received()).isEmpty();
    }

    @Test
    void aRefusalAfterShutdownIsReturnedAndRecordedNowhere() {
        var q = started(8, OverflowPolicy.FAIL);
        stopped(q);

        assertThat(q.offer(ANYONE, traces(5))).isInstanceOfSatisfying(DeliveryResult.Rejected.class, refusal -> {
            assertThat(refusal.reason()).isEqualTo(DeliveryReason.SHUTDOWN);
            assertThat(refusal.disposition()).isEqualTo(Disposition.RETRYABLE);
        });

        assertThat(flushed(q).isSuccess()).isTrue();
        assertThat(measured.lost()).isZero();
    }
}
