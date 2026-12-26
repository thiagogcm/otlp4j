package dev.nthings.otlp4j.service.internal;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.DeliveryResult.Accepted;
import dev.nthings.otlp4j.core.result.DeliveryResult.Partial;
import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// The merged result of a fan-out tells the sender the worst any peer did with its payload.
class FanOutConsumerTest {

    private static final Payload<TracesData> BATCH = Payload.of(TracesData.of(
            Resource.EMPTY, InstrumentationScope.of("lib"), List.of(Span.builder().name("s").build())));

    /// What the sender hears when each peer gives one of `answers`.
    private static DeliveryResult merged(DeliveryResult... answers) throws InterruptedException {
        var peers = Stream.of(answers).<Downstream<TracesData>>map(answer -> (_, _) -> answer).toList();
        return new FanOutConsumer<>(peers).consume(ConsumeContext.defaults(), BATCH);
    }

    @Test
    @DisplayName("a merge reports the worst-case partial count and what every peer said")
    void partials() throws InterruptedException {
        var merged = (Partial) merged(
                DeliveryResult.accepted(),
                DeliveryResult.partial(2, "disk full"),
                DeliveryResult.partial(5, "bad span"));
        assertThat(merged.rejectedItems()).isEqualTo(5);
        assertThat(merged.message()).contains("disk full", "bad span");
    }

    @Test
    @DisplayName("a retryable merge carries the longest retryAfter")
    void retryable() throws InterruptedException {
        var shortHint = DeliveryResult.throttled(Duration.ofSeconds(1), "one");
        var longHint = DeliveryResult.throttled(Duration.ofSeconds(3), "two");
        var merged = (Rejected) merged(shortHint, longHint);
        assertThat(merged.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(merged.retryAfter()).isEqualTo(Duration.ofSeconds(3));
    }

    @Test
    @DisplayName("a permanent peer makes the merge permanent, and drops the hint")
    void permanentDominates() throws InterruptedException {
        var cause = new RuntimeException("perm cause");
        var retryable = DeliveryResult.throttled(Duration.ofSeconds(5), "retry");
        var permanent = DeliveryResult.permanent("nope", cause);
        var merged = (Rejected) merged(retryable, permanent);
        assertThat(merged.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(merged.retryAfter()).isNull();
        // The permanent peer forced the disposition, so its cause is the one carried, even though a retryable peer
        // came first in the list.
        assertThat(merged.cause()).isSameAs(cause);
    }

    @Test
    @DisplayName("a merge invites the sender to divide the payload only when no peer has accepted it")
    void tooLarge() throws InterruptedException {
        var tooLarge = DeliveryResult.tooLarge("too large");
        var refused = (Rejected) merged(tooLarge, DeliveryResult.retryable("full"));
        assertThat(refused.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(refused.reason()).isEqualTo(DeliveryReason.TOO_LARGE);

        var acceptedByOne = (Rejected) merged(tooLarge, DeliveryResult.accepted());
        assertThat(acceptedByOne.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(acceptedByOne.reason()).isEqualTo(DeliveryReason.LOCAL_FAILURE);
    }

    @Test
    void aPeerThatWaitsDoesNotDelayTheOthers() throws Exception {
        var meeting = new CyclicBarrier(3);
        Downstream<TracesData> waits = (_, _) -> {
            try {
                meeting.await(5, TimeUnit.SECONDS);
            } catch (BrokenBarrierException | TimeoutException alone) {
                return DeliveryResult.retryable("the peers did not run together");
            }
            return DeliveryResult.accepted();
        };

        var result = new FanOutConsumer<>(List.of(waits, waits, waits)).consume(ConsumeContext.defaults(), BATCH);

        assertThat(result).isInstanceOf(Accepted.class);
    }

    @Test
    void anInterruptionReachesEveryPeerThatWaits() throws Exception {
        var entered = new CountDownLatch(2);
        var interrupted = new CountDownLatch(2);
        Downstream<TracesData> hangs = (_, _) -> {
            entered.countDown();
            try {
                new CountDownLatch(1).await();
                return DeliveryResult.accepted();
            } catch (InterruptedException abandoned) {
                interrupted.countDown();
                throw abandoned;
            }
        };
        var queued = new Queued();
        var request = Thread.ofVirtual().start(() -> {
            try {
                new FanOutConsumer<>(List.of(hangs, hangs, queued)).consume(ConsumeContext.defaults(), BATCH);
            } catch (InterruptedException expected) {
                // The sender has gone away.
            }
        });
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

        request.interrupt();

        assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(request.join(Duration.ofSeconds(5))).isTrue();
        assertThat(queued.payloads).hasValue(1);
    }

    /// A consumer that answers at once, as a queue does.
    private static final class Queued implements Downstream<TracesData> {

        private final AtomicInteger payloads = new AtomicInteger();

        @Override
        public DeliveryResult consume(ConsumeContext context, Payload<TracesData> data) {
            payloads.incrementAndGet();
            return DeliveryResult.accepted();
        }

        @Override
        public boolean answersAtOnce() {
            return true;
        }
    }
}
