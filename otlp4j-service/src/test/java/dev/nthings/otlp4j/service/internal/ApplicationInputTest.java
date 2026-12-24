package dev.nthings.otlp4j.service.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class ApplicationInputTest {

    private static final TracesData BATCH = new TracesData(List.of());

    @Test
    void aFlushWaitsForTheSubmissionsBeforeItAndNotForLaterOnes() throws Exception {
        var deliveries = new LinkedBlockingQueue<CompletableFuture<DeliveryResult>>();
        Downstream<TracesData> downstream = (_, _) -> {
            var delivery = new CompletableFuture<DeliveryResult>();
            deliveries.add(delivery);
            return delivery.join();
        };
        var input = new ApplicationInput<>(downstream, Clock.systemUTC());
        input.start();

        Thread.startVirtualThread(new FutureTask<>(() -> input.submit(BATCH, ConsumeContext.defaults())));
        var first = deliveries.take();
        var flush = new FutureTask<>(() -> input.flush(TimeBudget.of(Duration.ofSeconds(5))));
        var flushing = Thread.startVirtualThread(flush);
        await().until(() -> flushing.getState() == Thread.State.TIMED_WAITING);
        Thread.startVirtualThread(new FutureTask<>(() -> input.submit(BATCH, ConsumeContext.defaults())));
        var later = deliveries.take();
        assertThat(flush.isDone()).isFalse();

        first.complete(DeliveryResult.accepted());

        assertThat(flush.get(2, TimeUnit.SECONDS).isSuccess()).isTrue();
        assertThat(later).isNotDone();
    }
}
