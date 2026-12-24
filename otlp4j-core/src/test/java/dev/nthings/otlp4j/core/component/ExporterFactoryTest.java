package dev.nthings.otlp4j.core.component;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.TracesData;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/// The exporters that [ExporterFactory] makes of a function.
@Timeout(10)
class ExporterFactoryTest {

    private static final ComponentContext CTX = ComponentContext.of("capture");

    private final Payload<TracesData> payload = Payload.of(new TracesData(List.of()));

    @Test
    void aBatchIsAcceptedWhenTheHandlerReturnsAndItsExceptionReachesTheGateway() throws Exception {
        var handled = new ArrayList<SignalData>();
        var failure = new IOException("disk full");

        var storing = ExporterFactory.of("store", handled::add).create(CTX, Signal.TRACES);
        var failing = ExporterFactory.of("store", _ -> {
            throw failure;
        }).create(CTX, Signal.TRACES);

        assertThat(storing.consume(ConsumeContext.defaults(), payload)).isEqualTo(DeliveryResult.accepted());
        assertThat(handled).containsExactly(payload.data());
        assertThatThrownBy(() -> failing.consume(ConsumeContext.defaults(), payload)).isSameAs(failure);
    }

    @Test
    void aFunctionOfThePayloadSeesTheClientsHeadersAndDecidesTheResult() throws Exception {
        var refusal = DeliveryResult.permanent("unknown tenant");
        var exporter = ExporterFactory.ofConsumer("tenants", (context, _) ->
                context.metadata().header("x-tenant").contains("acme") ? DeliveryResult.accepted() : refusal)
                .create(CTX, Signal.TRACES);
        var acme = ConsumeContext.of(new ClientMetadata(Map.of("x-tenant", List.of("acme"))), Deadline.never());

        assertThat(exporter.consume(acme, payload)).isEqualTo(DeliveryResult.accepted());
        assertThat(exporter.consume(ConsumeContext.defaults(), payload)).isSameAs(refusal);
    }

    @Test
    void anUninterruptedExporterFinishesThePayloadOfASenderThatGaveUp() throws Exception {
        var entered = new CountDownLatch(1);
        var senderHasLeft = new CountDownLatch(1);
        var stored = new CountDownLatch(1);
        var exporter = ExporterFactory.of("store", _ -> {
            entered.countDown();
            senderHasLeft.await();
            stored.countDown();
        }).uninterrupted().create(CTX, Signal.TRACES);
        var request = new FutureTask<>(() -> exporter.consume(ConsumeContext.defaults(), payload));
        var sender = Thread.ofVirtual().start(request);
        entered.await();

        sender.interrupt();

        assertThatThrownBy(request::get).hasCauseInstanceOf(InterruptedException.class);
        senderHasLeft.countDown();
        assertThat(stored.await(5, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void anUninterruptedExporterClosesAfterThePayloadOfASenderThatGaveUp() throws Exception {
        var entered = new CountDownLatch(1);
        var destinationAnswers = new CountDownLatch(1);
        var events = new CopyOnWriteArrayList<String>();
        var exporter = new ClosableStore(events, () -> {
            entered.countDown();
            destinationAnswers.await();
            return DeliveryResult.accepted();
        }).uninterrupted().create(CTX, Signal.TRACES);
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
