package dev.nthings.otlp4j.transport.internal.queue;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("What the exporter hands to its queue")
class EncodingExporterTest {

    @DisplayName("a queue that does not batch is given the forwarded headers and not the sender's credentials")
    @Test
    void aQueueWithoutBatchingHoldsOnlyForwardedHeaders() throws Exception {
        var id = ComponentId.parse("out");
        var held = new CopyOnWriteArrayList<ClientMetadata>();
        var queue = ExporterQueue.inFrontOf((context, _) -> {
            held.add(context.metadata());
            return DeliveryResult.acceptedStage(new Provenance(id, ComponentKind.EXPORTER, TRACES));
        }, new DeliveryQueuePolicy(1024, 1, OverflowPolicy.FAIL, null, null), id, TRACES,
                OtlpExporterConfig.builder().forwardHeaders("x-tenant").build(), GatewayMetrics.noop());
        queue.start();
        var client = new ClientMetadata(
                Map.of("x-tenant", List.of("acme"), "authorization", List.of("Bearer secret")));

        queue.consume(ConsumeContext.of(client, Deadline.never()),
                Payload.of(TRACES, Fixtures.traceData(Fixtures.span("work", Span.Kind.SERVER))));
        queue.shutdown(TimeBudget.of(Duration.ofSeconds(5)));

        assertThat(held).singleElement().satisfies(metadata ->
                assertThat(metadata.headers()).containsOnly(Map.entry("x-tenant", List.of("acme"))));
    }
}
