package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// Whose telemetry a destination is told it receives, when the exporter forwards client headers.
@Timeout(60)
@DisplayName("Forwarded client headers")
class ForwardedHeadersWireTest {

    private static final Duration BUDGET = Duration.ofSeconds(10);

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    /// A request the destination accepted.
    private record Received(ClientMetadata metadata, List<String> spanNames) {}

    private final List<Received> requests = new CopyOnWriteArrayList<>();

    private OtlpExporter toDestination(OtlpProtocol protocol) {
        var destination = cleanup.server(Loopback.receiver(protocol).open(SignalConsumers.of(TRACES, (context, payload) -> {
            requests.add(new Received(
                    context.metadata(), payload.data().spans().stream().map(Span::name).toList()));
            return DeliveryResult.accepted();
        })));
        return Loopback.exporter(protocol, destination.port());
    }

    private static OtlpClient tenant(String name, OtlpProtocol protocol, int port) {
        return cleanup.client(Loopback.exporter(protocol, port)
                .withHeaders(Map.of("X-Tenant", name, "authorization", "Bearer secret-of-" + name))
                .open());
    }

    private static TracesData span(String name) {
        return Fixtures.traceData(Fixtures.span(name, Span.Kind.SERVER));
    }

    @ParameterizedTest
    @EnumSource(OtlpProtocol.class)
    @DisplayName("a gateway that batches keeps tenants apart, names each to the destination, and leaks nothing else")
    void aBatchingGatewayForwardsEachTenant(OtlpProtocol protocol) throws InterruptedException {
        var builder = Gateway.builder();
        var in = builder.receiver(Loopback.receiver(protocol));
        builder.traces().from(in).to(toDestination(protocol).withForwardedHeaders("X-Tenant"));
        var gateway = cleanup.server(builder.start());
        var port = gateway.port(in);
        var acme = tenant("acme", protocol, port);
        var globex = tenant("globex", protocol, port);

        for (var i = 0; i < 3; i++) {
            for (var sent : List.of(acme.export(span("acme")), globex.export(span("globex")))) {
                assertThat(sent).isInstanceOf(DeliveryResult.Accepted.class);
            }
        }
        assertThat(gateway.flush(BUDGET).isSuccess()).isTrue();

        assertThat(requests).allSatisfy(request -> {
            assertThat(request.metadata().header("authorization")).isEmpty();
            assertThat(request.spanNames()).containsOnly(request.metadata().header("x-tenant").getFirst());
        });
        assertThat(requests.stream().flatMap(request -> request.spanNames().stream()))
                .containsExactlyInAnyOrder("acme", "acme", "acme", "globex", "globex", "globex");
    }

    @ParameterizedTest
    @EnumSource(OtlpProtocol.class)
    @DisplayName("without a queue, a repeated header arrives with every value in order")
    void aSynchronousExportForwardsEveryValue(OtlpProtocol protocol) throws InterruptedException {
        var pipeline = pipeline(toDestination(protocol).withoutQueue().withForwardedHeaders("x-tenant"));

        assertThat(submit(pipeline, "acme", "globex")).isInstanceOf(DeliveryResult.Accepted.class);

        assertThat(requests).singleElement().satisfies(request ->
                assertThat(request.metadata().header("x-tenant")).containsExactly("acme", "globex"));
    }

    @Test
    @DisplayName("a value that would not arrive unchanged is refused while its sender can be told")
    void aValueThatCannotBeForwardedIsRefusedBeforeTheQueue() throws InterruptedException {
        var pipeline = pipeline(toDestination(OtlpProtocol.GRPC).withForwardedHeaders("x-tenant"));

        assertThat(submit(pipeline, "são-paulo")).isInstanceOfSatisfying(DeliveryResult.Rejected.class, refusal ->
                assertThat(refusal.disposition()).isEqualTo(Disposition.PERMANENT));

        assertThat(pipeline.flush(BUDGET).isSuccess()).isTrue();
        assertThat(requests).isEmpty();
    }

    private static Pipeline<TracesData> pipeline(OtlpExporter exporter) {
        return cleanup.client(Pipeline.traces().to(exporter).start());
    }

    private static DeliveryResult submit(Pipeline<TracesData> pipeline, String... tenant) throws InterruptedException {
        var client = new ClientMetadata(Map.of("x-tenant", List.of(tenant)));
        return pipeline.submit(span("work"), ConsumeContext.of(client, Deadline.never()));
    }
}
