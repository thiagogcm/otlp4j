package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.testing.Fixtures;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// The receiver and the exporter as components of a gateway.
@Timeout(60)
@DisplayName("OTLP in a gateway")
class OtlpGatewayTest {

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @DisplayName("a receiver and an exporter that share an id forward telemetry through connections of their own")
    @ParameterizedTest
    @EnumSource
    void aGatewayForwardsWhatItReceives(OtlpProtocol protocol) throws InterruptedException {
        var received = new CopyOnWriteArrayList<TracesData>();
        var destination = cleanup.server(Loopback.receiver(protocol)
                .open(SignalConsumers.of(TRACES, Consumers.collecting(received))));
        var builder = Gateway.builder();
        var in = builder.receiver(Loopback.receiver(protocol));
        builder.traces().from(in).to(builder.exporter(Loopback.exporter(protocol, destination.port())));
        var gateway = cleanup.server(builder.start());
        var sent = Fixtures.traceData(Fixtures.span("GET /cart", Span.Kind.SERVER));

        var result = cleanup.client(Loopback.exporter(protocol, gateway.port(in)).open()).export(sent);

        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);
        // The queue acknowledged the batch, so it may still be on its way.
        assertThat(gateway.flush(Duration.ofSeconds(10)).isSuccess()).isTrue();
        assertThat(received).containsExactly(sent);
    }

    @DisplayName("a queue in front of another exporter keeps its telemetry through an outage")
    @Test
    void aQueueInFrontOfAnotherExporter() throws InterruptedException {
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
