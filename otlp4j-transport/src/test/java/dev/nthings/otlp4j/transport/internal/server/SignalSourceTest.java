package dev.nthings.otlp4j.transport.internal.server;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("SignalSource")
class SignalSourceTest {

    private static final ComponentId RECEIVER = ComponentId.parse("otlp/in");

    private final RecordingGatewayMetrics registry = new RecordingGatewayMetrics();

    private SignalSource<TracesData> source(SignalConsumer<TracesData> consumer) {
        return new SignalSource<>(TRACES, RECEIVER, Downstream.of(consumer, "traces"), registry);
    }

    private long received(String outcome) {
        return registry.counterValue("otlp4j.receiver.request.items", series(outcome));
    }

    private static Map<String, String> series(String outcome) {
        return Map.of(GatewayMetrics.COMPONENT, "otlp/in", GatewayMetrics.SIGNAL, "traces",
                GatewayMetrics.OUTCOME, outcome);
    }

    private static Payload<TracesData> payload() {
        return Payload.of(Fixtures.traceData(Fixtures.span("a", Span.Kind.SERVER)));
    }

    private static DeliveryResult dispatch(SignalSource<TracesData> source) throws InterruptedException {
        return source.dispatch(ConsumeContext.defaults(), payload());
    }

    @DisplayName("dispatch returns a retryable NO_CONSUMER rejection when no consumer is attached")
    @Test
    void dispatchWithoutConsumerReturnsNoConsumer() throws InterruptedException {
        var result = dispatch(new SignalSource<>(TRACES, RECEIVER, null, registry));
        assertThat(result).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
            assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
            assertThat(rejected.reason()).isEqualTo(DeliveryReason.NO_CONSUMER);
            assertThat(rejected.message()).contains("no consumer attached for TracesData");
        });
        assertThat(received("retryable")).isEqualTo(1);
    }

    @DisplayName("dispatch invokes the routed consumer once per payload")
    @Test
    void dispatchInvokesAttachedConsumer() throws InterruptedException {
        var hits = new AtomicInteger();
        var source = source(accepting(hits));

        assertThat(dispatch(source)).isInstanceOf(DeliveryResult.Accepted.class);
        dispatch(source);
        assertThat(hits.get()).isEqualTo(2);
        assertThat(received("accepted")).isEqualTo(2);
    }

    @DisplayName("an exception of the consumer is a retryable rejection")
    @Test
    void dispatchNormalizesAConsumerException() throws InterruptedException {
        var source = source((_, _) -> {
            throw new IOException("boom");
        });

        assertThat(dispatch(source)).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
            assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
            assertThat(rejected.message()).contains("boom");
        });
    }

    @DisplayName("a request is measured until its consumer answers")
    @Test
    void requestIsMeasuredUntilItsConsumerAnswers() throws InterruptedException {
        var source = source((_, _) -> {
            Thread.sleep(20);
            return DeliveryResult.accepted();
        });

        var startedAt = System.nanoTime();
        dispatch(source);

        assertThat(received("accepted")).isEqualTo(1);
        assertThat(registry.durations("otlp4j.receiver.request.duration", series("accepted")))
                .singleElement(InstanceOfAssertFactories.LONG)
                .isBetween(Duration.ofMillis(20).toNanos(), System.nanoTime() - startedAt);
    }

    @DisplayName("an error of the consumer is counted as the retryable rejection its sender gets")
    @Test
    void errorIsRetryable() {
        var source = source((_, _) -> {
            throw new OutOfMemoryError("Java heap space");
        });

        assertThatThrownBy(() -> dispatch(source))
                .isInstanceOf(OutOfMemoryError.class);
        assertThat(received("retryable")).isEqualTo(1);
        assertThat(received("permanent")).isZero();
    }

    private static SignalConsumer<TracesData> accepting(AtomicInteger hits) {
        return (_, _) -> {
            hits.incrementAndGet();
            return DeliveryResult.accepted();
        };
    }
}
