package dev.nthings.otlp4j.transport.internal.queue;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.internal.client.ExporterSettings;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("What the exporter hands to its queue")
class EncodingExporterTest {

    @DisplayName("a queue that does not batch is given the forwarded headers and not the sender's credentials")
    @Test
    void aQueueWithoutBatchingHoldsOnlyForwardedHeaders() throws Exception {
        var held = new CopyOnWriteArrayList<ClientMetadata>();
        var queue = ExporterQueue.inFrontOf((context, _) -> {
            held.add(context.metadata());
            return DeliveryResult.accepted();
        }, ComponentContext.of("out"), TRACES, QueuePolicy.defaults().withoutBatching(),
                ExporterSettings.defaults(OtlpProtocol.GRPC)
                        .with(draft -> draft.forwardedHeaders = Set.of("x-tenant")));
        queue.start();
        var client = new ClientMetadata(
                Map.of("x-tenant", List.of("acme"), "authorization", List.of("Bearer secret")));

        queue.consume(ConsumeContext.of(client, Deadline.never()),
                Payload.of(Fixtures.traceData(Fixtures.span("work", Span.Kind.SERVER))));
        queue.shutdown(TimeBudget.of(Duration.ofSeconds(5)));

        assertThat(held).singleElement().satisfies(metadata ->
                assertThat(metadata.headers()).containsOnly(Map.entry("x-tenant", List.of("acme"))));
    }

    @DisplayName("the queue of another exporter holds the encoded request in place of the batch, and every header")
    @Test
    void aQueueInFrontOfAnotherExporterHoldsEncodedRequests() throws Exception {
        var metadata = new CopyOnWriteArrayList<ClientMetadata>();
        var delivered = new CopyOnWriteArrayList<Payload<TracesData>>();
        var queue = ExporterQueue.inFrontOf((context, payload) -> {
            metadata.add(context.metadata());
            delivered.add(payload);
            return DeliveryResult.accepted();
        }, ComponentContext.of("archive"), TRACES, QueuePolicy.defaults().withoutBatching());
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
