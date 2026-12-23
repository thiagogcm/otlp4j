package dev.nthings.otlp4j.components.memory;

import static dev.nthings.otlp4j.components.support.TestPayloads.traces;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.components.support.RecordingConsumer;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class MemoryLimiterProcessorTest {

    private static final ConsumeContext CTX = ConsumeContext.defaults();
    private static final TimeBudget SHUTDOWN = TimeBudget.of(Duration.ofSeconds(5));
    private static final Duration RETRY_AFTER = Duration.ofSeconds(2);

    private final AtomicLong used = new AtomicLong();
    private final RecordingGatewayMetrics metrics = new RecordingGatewayMetrics();
    private final RecordingConsumer<TracesData> next = new RecordingConsumer<>();
    private final MemoryLimiterProcessor<TracesData> processor = new MemoryLimiterProcessor<>(
            new CreateContext(ComponentId.parse("memory_limiter"), ComponentContext.defaults().withMetrics(metrics)),
            SignalDescriptor.TRACES,
            new MemoryLimiterConfig(Duration.ofSeconds(1), 200, RETRY_AFTER), used::get, next);

    @AfterEach
    void shutdown() {
        processor.shutdown(SHUTDOWN);
    }

    @Test
    void refusesRetryablyFromTheLimitOnAndForwardsNothing() throws InterruptedException {
        used.set(200);
        processor.measure();

        assertThat(consume()).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
            assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
            assertThat(rejected.retryAfter()).isEqualTo(RETRY_AFTER);
            assertThat(rejected.message()).contains("memory limit");
        });
        assertThat(next.received()).isEmpty();
        assertThat(metrics.counterValue("otlp4j.processor.refused.items")).isEqualTo(1);
    }

    @Test
    void admitsAgainOnceTheMemoryIsBelowTheLimit() throws InterruptedException {
        used.set(200);
        processor.measure();
        assertThat(consume()).isInstanceOf(DeliveryResult.Rejected.class);

        used.set(199);
        processor.measure();
        assertThat(consume()).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(next.received()).hasSize(1);
    }

    @Test
    void measuresBeforeTheFirstPayload() throws InterruptedException {
        used.set(200);
        processor.start();

        assertThat(consume()).isInstanceOf(DeliveryResult.Rejected.class);
    }

    @Test
    void refusesRetryablyAfterShutdown() throws InterruptedException {
        processor.shutdown(SHUTDOWN);

        assertThat(consume()).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
            assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
            assertThat(rejected.reason()).isEqualTo(DeliveryReason.SHUTDOWN);
        });
        assertThat(next.received()).isEmpty();
    }

    private DeliveryResult consume() throws InterruptedException {
        return processor.consume(CTX, traces(1));
    }
}
