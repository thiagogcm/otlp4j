package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.traces;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.delivery.storage.StoredPayload;
import dev.nthings.otlp4j.core.delivery.storage.WeighedPayload;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/// When a batch may be taken and what it holds, with an explicit clock. Batches are ready at 10 bytes,
/// hold at most 20, and time out after 100 nanoseconds. The capacity is 60.
class BacklogTest {

    private final Backlog<TracesData> backlog = new Backlog<>(new QueuePolicy(
            60, 1, OverflowPolicy.DROP_OLDEST, new BatchPolicy(10, 20, Duration.ofNanos(100), Set.of()), null, null),
            EntryLimits.NONE);

    private static WeighedPayload<TracesData> weighing(long bytes) {
        return new WeighedPayload<>(traces(1), bytes);
    }

    private static ClientMetadata tenant(String name) {
        return new ClientMetadata(Map.of("x-tenant", List.of(name)));
    }

    private static List<Long> weights(Batch<TracesData> batch) {
        return batch.arrivals().stream().map(Batch.Arrival::part).map(StoredPayload::bytes).toList();
    }

    @Test
    void aBatchBelowTheMinimumWaitsForItsOwnTimeout() {
        backlog.add(weighing(4), tenant("a"), List.of(), 0);
        backlog.add(weighing(5), tenant("b"), List.of(), 60);

        assertThat(backlog.take(99)).isNull();
        assertThat(backlog.nanosUntilReady(99)).hasValue(1);

        assertThat(weights(backlog.take(100))).containsExactly(4L);
        assertThat(backlog.take(100)).isNull();
        assertThat(backlog.nanosUntilReady(100)).hasValue(60);
        assertThat(weights(backlog.take(160))).containsExactly(5L);
        assertThat(backlog.nanosUntilReady(160)).isEmpty();
    }

    @Test
    void aReadyBatchGrowsToTheCapWhileNoWorkerTakesIt() {
        backlog.add(weighing(10), ClientMetadata.empty(), List.of(), 0);
        backlog.add(weighing(6), ClientMetadata.empty(), List.of(), 0);
        backlog.add(weighing(5), ClientMetadata.empty(), List.of(), 0);

        assertThat(weights(backlog.take(0))).containsExactly(10L, 6L);
        // The payload that did not fit started a batch of its own, which is still filling.
        assertThat(backlog.take(0)).isNull();
        assertThat(weights(backlog.take(100))).containsExactly(5L);
    }

    @Test
    void aBatchThatIsTakenOrClosedAcceptsNothingMore() {
        backlog.add(weighing(10), ClientMetadata.empty(), List.of(), 0);
        var taken = backlog.take(0);
        backlog.add(weighing(3), ClientMetadata.empty(), List.of(), 0);
        backlog.closeAll();
        backlog.add(weighing(4), ClientMetadata.empty(), List.of(), 0);

        assertThat(weights(taken)).containsExactly(10L);
        assertThat(weights(backlog.take(0))).containsExactly(3L);
        assertThat(backlog.take(0)).isNull();
    }

    @Test
    void aFailedDeliveryHoldsBackItsOwnPartitionUntilItIsFinished() {
        backlog.add(weighing(10), tenant("a"), List.of(), 0);
        var failed = backlog.take(0);
        backlog.postpone(failed, failed.remaining(failed.arrivals(), dueAt(50)));
        backlog.add(weighing(11), tenant("a"), List.of(), 0);
        backlog.add(weighing(12), tenant("b"), List.of(), 0);

        var other = backlog.take(0);
        assertThat(weights(other)).containsExactly(12L);
        backlog.finish(other);
        assertThat(backlog.take(49)).isNull();
        assertThat(backlog.nanosUntilReady(49)).hasValue(1);

        var redelivered = backlog.take(50);
        assertThat(weights(redelivered)).containsExactly(10L);
        assertThat(backlog.take(50)).isNull();
        backlog.finish(redelivered);
        assertThat(weights(backlog.take(50))).containsExactly(11L);
        assertThat(backlog.heldBytes()).isEqualTo(11);
    }

    @Test
    void aPostponedBatchKeepsTheRoomAndTheBarrierOfWhatIsLeftOfIt() {
        backlog.add(weighing(4), ClientMetadata.empty(), List.of(), 0);
        backlog.add(weighing(6), ClientMetadata.empty(), List.of(), 0);
        var barrier = backlog.lastSequence();
        var batch = backlog.take(0);

        var left = batch.remaining(batch.arrivals().subList(1, 2), dueAt(50));
        backlog.postpone(batch, left);

        assertThat(backlog.heldBytes()).isEqualTo(6);
        assertThat(backlog.canMakeRoomFor(55, 1)).isFalse();
        assertThat(backlog.isFinishedThrough(barrier)).isFalse();
        backlog.finish(backlog.take(50));
        assertThat(backlog.heldBytes()).isZero();
        assertThat(backlog.isFinishedThrough(barrier)).isTrue();
    }

    private static Batch.Redelivery dueAt(long time) {
        return new Batch.Redelivery(1, 0, new Batch.Attempts(1, 0), time);
    }

    @Test
    void reservedRoomIsTakenButNothingIsEvictedForIt() {
        backlog.add(weighing(30), tenant("a"), List.of(), 0);
        backlog.reserve(30, 1);

        assertThat(backlog.hasRoomFor(1, 1)).isFalse();
        // Of the first payload's room, which is the only one that could go.
        assertThat(backlog.canMakeRoomFor(30, 1)).isTrue();
        assertThat(backlog.canMakeRoomFor(31, 1)).isFalse();
        assertThat(backlog.makeRoomFor(20, 1)).as("there is room besides the reservation").isEmpty();
        assertThat(backlog.heldBytes()).isEqualTo(30);

        backlog.release(30, 1);
        assertThat(backlog.hasReservations()).isFalse();
        assertThat(backlog.makeRoomFor(31, 1)).hasSize(1);
    }

    @Test
    void makingRoomEvictsPayloadsInTheOrderTheyArrivedWhateverTheirBatch() {
        backlog.add(weighing(10), tenant("a"), List.of(), 0);
        var inDelivery = backlog.take(0);
        backlog.add(weighing(8), tenant("a"), List.of(), 0);
        backlog.add(weighing(9), tenant("b"), List.of(), 0);
        // Tenant c is ready before the older batches of a and b.
        backlog.add(weighing(18), tenant("c"), List.of(), 0);
        backlog.add(weighing(7), tenant("a"), List.of(), 0);

        var evicted = backlog.makeRoomFor(20, 1);

        assertThat(evicted).extracting(StoredPayload::bytes).containsExactly(8L, 9L);
        assertThat(backlog.hasRoomFor(20, 1)).isTrue();
        // Only 50 bytes can ever be freed while the first batch is being delivered.
        assertThat(backlog.makeRoomFor(51, 1)).isEmpty();
        assertThat(backlog.heldBytes()).isEqualTo(10 + 18 + 7);
        backlog.finish(inDelivery);
        assertThat(backlog.heldBytes()).isEqualTo(18 + 7);
    }

    @Test
    void aBatchThatLostItsOldestPayloadStillHoldsBackTheBarrier() {
        backlog.add(weighing(4), ClientMetadata.empty(), List.of(), 0);
        backlog.add(weighing(5), ClientMetadata.empty(), List.of(), 0);
        backlog.closeAll();
        var barrier = backlog.lastSequence();

        backlog.makeRoomFor(55, 1);
        backlog.add(weighing(20), ClientMetadata.empty(), List.of(), 0);

        assertThat(backlog.isFinishedThrough(barrier)).isFalse();
        var remaining = backlog.take(0);
        assertThat(weights(remaining)).containsExactly(5L);
        assertThat(backlog.isFinishedThrough(barrier)).isFalse();
        backlog.finish(remaining);
        assertThat(backlog.isFinishedThrough(barrier)).isTrue();
    }

    @Test
    void anEvictedBatchDoesNotHoldBackTheBarrier() {
        backlog.add(weighing(20), ClientMetadata.empty(), List.of(), 0);
        var barrier = backlog.lastSequence();
        assertThat(backlog.isFinishedThrough(barrier)).isFalse();

        backlog.makeRoomFor(60, 1);

        assertThat(backlog.isFinishedThrough(barrier)).isTrue();
        assertThat(backlog.hasWaiting()).isFalse();
    }

    @Test
    void eachPayloadAlsoCountsWithWhatTrackingItTakes() {
        var tracking = new Backlog<TracesData>(
                new QueuePolicy(60, 1, OverflowPolicy.DROP_OLDEST, null, null, null), new EntryLimits(15, 100));
        tracking.add(weighing(1), ClientMetadata.empty(), List.of(), 0);
        tracking.add(weighing(2), ClientMetadata.empty(), List.of(), 0);

        assertThat(tracking.heldBytes()).isEqualTo(33);
        assertThat(tracking.hasRoomFor(12, 1)).isTrue();
        assertThat(tracking.hasRoomFor(12, 2)).isFalse();
        assertThat(tracking.canHold(60, 1)).isFalse();

        assertThat(tracking.makeRoomFor(13, 1)).extracting(StoredPayload::bytes).containsExactly(1L);
        var batch = tracking.take(0);
        assertThat(tracking.canMakeRoomFor(43, 1)).isFalse();
        tracking.finish(batch);
        assertThat(tracking.heldBytes()).isZero();
    }

    @Test
    void theNumberOfPayloadsIsLimitedToo() {
        var two = new Backlog<TracesData>(
                new QueuePolicy(60, 1, OverflowPolicy.DROP_OLDEST, null, null, null), new EntryLimits(0, 2));
        two.add(weighing(1), ClientMetadata.empty(), List.of(), 0);
        two.add(weighing(2), ClientMetadata.empty(), List.of(), 0);

        assertThat(two.canHold(1, 3)).isFalse();
        assertThat(two.hasRoomFor(1, 1)).isFalse();
        assertThat(two.makeRoomFor(1, 1)).extracting(StoredPayload::bytes).containsExactly(1L);

        var batch = two.take(0);
        assertThat(two.canMakeRoomFor(1, 2)).isFalse();
        two.finish(batch);
        assertThat(two.hasRoomFor(1, 2)).isTrue();
    }
}
