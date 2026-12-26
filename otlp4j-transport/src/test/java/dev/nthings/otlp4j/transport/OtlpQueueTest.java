package dev.nthings.otlp4j.transport;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.testing.Fixtures;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
@DisplayName("The queue in front of an exporter of any kind")
class OtlpQueueTest {

    @DisplayName("keeps the telemetry through an outage")
    @Test
    void outage() throws InterruptedException {
        var attempts = new AtomicInteger();
        var stored = new CopyOnWriteArrayList<SignalData>();
        var store = ExporterFactory.of("store", batch -> {
            if (attempts.incrementAndGet() < 3) {
                throw new IOException("the disk is not there yet");
            }
            stored.add(batch);
        });
        var quickly = RedeliveryPolicy.defaults().withBackoff(
                BackoffPolicy.defaults().withDelays(Duration.ofMillis(5), Duration.ofMillis(5)));
        var sent = Fixtures.traceData(Fixtures.span("GET /cart", Span.Kind.SERVER));

        try (var pipeline = Pipeline.traces()
                .to(OtlpQueue.inFrontOf(store, QueuePolicy.defaults().withRedelivery(quickly)))
                .start()) {
            assertThat(pipeline.submit(sent)).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(pipeline.flush(Duration.ofSeconds(10)).isSuccess()).isTrue();
        }

        assertThat(stored).containsExactly(sent);
    }
}
