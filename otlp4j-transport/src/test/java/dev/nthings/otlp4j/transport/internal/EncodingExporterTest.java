package dev.nthings.otlp4j.transport.internal;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ShutdownContext;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("What the exporter hands to its queue")
class EncodingExporterTest {

    @DisplayName("a queue that does not batch is given the forwarded headers and not the sender's credentials")
    @Test
    void aQueueWithoutBatchingHoldsOnlyForwardedHeaders() {
        var queue = new RecordingQueue();
        var id = ComponentId.parse("out");
        var exporter = new EncodingExporter<>(
                queue, id, TRACES, Set.of("x-tenant"), 1024 * 1024, false, (items, reason) -> { });
        var client = new ClientMetadata(Optional.empty(),
                Map.of("x-tenant", List.of("acme"), "authorization", List.of("Bearer secret")));

        exporter.consume(ConsumeContext.of(client, Deadline.never()),
                Payload.of(TRACES, Fixtures.traceData(Fixtures.span("work", Span.Kind.SERVER))));

        assertThat(queue.clients).singleElement().satisfies(queued ->
                assertThat(queued.headers()).containsOnly(Map.entry("x-tenant", List.of("acme"))));
    }

    private static final class RecordingQueue implements Exporter<TracesData> {

        private final List<ClientMetadata> clients = new CopyOnWriteArrayList<>();

        @Override
        public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<TracesData> data) {
            clients.add(context.metadata());
            return DeliveryResult.acceptedStage(
                    new Provenance(ComponentId.parse("queue"), ComponentKind.EXPORTER, TRACES));
        }

        @Override
        public CompletionStage<Void> start() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> shutdown(ShutdownContext context) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
