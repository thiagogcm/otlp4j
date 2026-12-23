package dev.nthings.otlp4j.core.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/// A request context is cancelled by its source or its deadline, each callback runs once, and closing
/// the context ends both.
@Timeout(5)
class RequestContextTest {

    private static final Clock CLOCK = Clock.systemUTC();

    @Test
    void theSourceCancelsTheContextAndRunsEachCallbackOnce() throws InterruptedException {
        var source = new CompletableFuture<Void>();
        var context = RequestContext.open(ClientMetadata.empty(), Deadline.never(), CLOCK, source, List.of());
        var calls = new AtomicInteger();
        var cancelled = new CountDownLatch(1);
        context.onCancel(() -> {
            calls.incrementAndGet();
            cancelled.countDown();
        });

        source.complete(null);

        assertThat(cancelled.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(context.isCancelled()).isTrue();
        context.onCancel(calls::incrementAndGet);
        assertThat(calls).hasValue(2);
    }

    @Test
    void closingBeforeTheDeadlineStopsCancellation() {
        var context = RequestContext.open(
                ClientMetadata.empty(), Deadline.after(Duration.ofMillis(50), CLOCK), CLOCK, new CompletableFuture<>(), List.of());
        var calls = new AtomicInteger();
        context.onCancel(calls::incrementAndGet);

        context.close();

        await().pollDelay(Duration.ofMillis(150)).atMost(Duration.ofMillis(500))
                .untilAsserted(() -> assertThat(calls).hasValue(0));
    }

    @Test
    void closingBeforeTheSourceCancelsStopsCancellation() {
        var source = new CompletableFuture<Void>();
        var context = RequestContext.open(ClientMetadata.empty(), Deadline.never(), CLOCK, source, List.of());
        var calls = new AtomicInteger();
        context.onCancel(calls::incrementAndGet);

        context.close();
        source.complete(null);

        await().pollDelay(Duration.ofMillis(100)).atMost(Duration.ofMillis(400))
                .untilAsserted(() -> assertThat(calls).hasValue(0));
    }
}
