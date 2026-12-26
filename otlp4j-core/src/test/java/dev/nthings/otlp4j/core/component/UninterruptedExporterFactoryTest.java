package dev.nthings.otlp4j.core.component;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class UninterruptedExporterFactoryTest {

    private final Payload<TracesData> payload = Payload.of(new TracesData(List.of()));

    @Test
    void anUninterruptedExporterClosesAfterThePayloadOfASenderThatGaveUp() throws Exception {
        var entered = new CountDownLatch(1);
        var destinationAnswers = new CountDownLatch(1);
        var events = new CopyOnWriteArrayList<String>();
        var exporter = new ClosableStore(events, () -> {
            entered.countDown();
            destinationAnswers.await();
            return DeliveryResult.accepted();
        }).uninterrupted().create(ComponentContext.of("store"), Signal.TRACES);
        var sender = Thread.ofVirtual().start(
                new FutureTask<>(() -> exporter.consume(ConsumeContext.defaults(), payload)));
        entered.await();
        sender.interrupt();
        sender.join();

        assertThatThrownBy(() -> exporter.flush(TimeBudget.of(Duration.ofMillis(50))))
                .isInstanceOf(TimeoutException.class);
        var shutdown = new FutureTask<Void>(() -> {
            exporter.shutdown(TimeBudget.of(Duration.ofSeconds(5)));
            return null;
        });
        Thread.ofVirtual().start(shutdown);
        destinationAnswers.countDown();
        shutdown.get();

        assertThat(events).containsExactly("stored", "closed");
    }

    /// An exporter with a resource to close.
    private record ClosableStore(List<String> events, Callable<DeliveryResult> destination)
            implements ExporterFactory {

        @Override
        public String type() {
            return "store";
        }

        @Override
        public <T extends SignalData> Exporter<T> create(ComponentContext ctx, Signal<T> signal) {
            return new Exporter<>() {

                @Override
                public DeliveryResult consume(ConsumeContext context, Payload<T> payload) throws Exception {
                    var result = destination.call();
                    events.add("stored");
                    return result;
                }

                @Override
                public void shutdown(TimeBudget budget) {
                    events.add("closed");
                }
            };
        }
    }
}
