package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("The queue in front of an exporter of any kind")
class OtlpQueueTest {

    @DisplayName("holds the encoded request in place of the batch, and every header")
    @Test
    void holdsEncodedRequests() throws Exception {
        var metadata = new CopyOnWriteArrayList<ClientMetadata>();
        var delivered = new CopyOnWriteArrayList<Payload<?>>();
        var archive = ExporterFactory.ofConsumer("archive", (context, payload) -> {
            metadata.add(context.metadata());
            delivered.add(payload);
            return DeliveryResult.accepted();
        });
        var queue = OtlpQueue.inFrontOf(archive, QueuePolicy.defaults().withoutBatching())
                .create(ComponentContext.of("archive"), TRACES);
        queue.start();
        var client = new ClientMetadata(Map.of("x-tenant", List.of("acme")));
        var batch = Fixtures.traceData(Fixtures.span("work", Span.Kind.SERVER));

        queue.consume(ConsumeContext.of(client, Deadline.never()), Payload.of(batch));
        queue.shutdown(TimeBudget.of(Duration.ofSeconds(5)));

        assertThat(metadata).containsExactly(client);
        assertThat(delivered).singleElement().satisfies(payload -> {
            assertThat(payload.data()).isEqualTo(batch).isNotSameAs(batch);
            assertThat(ExportRequests.encoded(payload)).isSameAs(payload);
        });
    }
}
