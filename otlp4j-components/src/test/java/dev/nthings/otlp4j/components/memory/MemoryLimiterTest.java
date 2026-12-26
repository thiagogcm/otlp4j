package dev.nthings.otlp4j.components.memory;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class MemoryLimiterTest {

    private static final Duration RETRY_AFTER = Duration.ofSeconds(2);

    @Test
    void refusesRetryablyFromTheLimitOnAndForwardsNothing() throws InterruptedException {
        var forwarded = new CopyOnWriteArrayList<TracesData>();
        var metrics = new RecordingGatewayMetrics();
        var builder = Gateway.builder().reportMetrics(metrics);
        var app = builder.input(TRACES);
        builder.traces().from(app)
                .via(MemoryLimiter.defaults().withLimitBytes(1).withRetryAfter(RETRY_AFTER))
                .to("capture", forwarded::add);
        // What the heap retains is known once the JVM has collected it.
        System.gc();

        try (var gateway = builder.start()) {
            assertThat(gateway.input(app).submit(Fixtures.traceData(Fixtures.span("span", Span.Kind.SERVER))))
                    .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                        assertThat(rejected.isRetryable()).isTrue();
                        assertThat(rejected.retryAfter()).isEqualTo(RETRY_AFTER);
                    });
        }

        assertThat(forwarded).isEmpty();
        assertThat(metrics.counterValue("otlp4j.processor.refused.items")).isEqualTo(1);
    }
}
