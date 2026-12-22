package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayRuntime;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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

    private OtlpExporterConfig.Builder toDestination(OtlpProtocol protocol) {
        var destination = cleanup.receiver(OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder().protocols(protocol).ephemeralPort().build())
                .route(TRACES, (context, payload) -> {
                    requests.add(new Received(
                            context.metadata(), payload.data().spans().stream().map(Span::name).toList()));
                    return DeliveryResult.acceptedStage(Consumers.PROV);
                })
                .build()
                .start());
        return OtlpExporterConfig.builder().protocol(protocol).endpoint("127.0.0.1", destination.port());
    }

    private static GatewayRuntime gateway(OtlpProtocol protocol, OtlpExporterConfig exporter) {
        var graph = Gateway.builder();
        var in = graph.receiver(ComponentId.parse("in"), new OtlpReceiverFactory(),
                OtlpReceiverConfig.builder().protocols(protocol).ephemeralPort().build());
        var out = graph.exporter(ComponentId.parse("out"), new OtlpExporterFactory(), exporter);
        graph.pipeline(PipelineId.of(TRACES), path -> path.from(in).to(out));
        var runtime = cleanup.runtime(graph.build());
        runtime.start();
        return runtime;
    }

    private static OtlpExporter tenant(String name, OtlpProtocol protocol, int port) {
        return cleanup.client(OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .protocol(protocol)
                        .endpoint("127.0.0.1", port)
                        .addHeader("X-Tenant", name)
                        .addHeader("authorization", "Bearer secret-of-" + name)
                        .build())
                .build()
                .start());
    }

    private static TracesData span(String name) {
        return Fixtures.traceData(Fixtures.span(name, Span.Kind.SERVER));
    }

    @ParameterizedTest
    @EnumSource(OtlpProtocol.class)
    @DisplayName("a gateway that batches keeps tenants apart, names each to the destination, and leaks nothing else")
    void aBatchingGatewayForwardsEachTenant(OtlpProtocol protocol) {
        var gateway = gateway(protocol, toDestination(protocol).forwardHeaders("X-Tenant").build());
        var port = gateway.boundPort(ComponentId.parse("in")).orElseThrow();
        var acme = tenant("acme", protocol, port);
        var globex = tenant("globex", protocol, port);

        for (var i = 0; i < 3; i++) {
            for (var sent : List.of(acme.export(TRACES, span("acme")), globex.export(TRACES, span("globex")))) {
                assertThat(sent.toCompletableFuture().join()).isInstanceOf(DeliveryResult.Accepted.class);
            }
        }
        assertThat(gateway.flush(BUDGET).toCompletableFuture().join().isSuccess()).isTrue();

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
    void aSynchronousExportForwardsEveryValue(OtlpProtocol protocol) {
        var pipeline = pipeline(toDestination(protocol).noQueue().forwardHeaders("x-tenant").build());

        assertThat(submit(pipeline, "acme", "globex")).isInstanceOf(DeliveryResult.Accepted.class);

        assertThat(requests).singleElement().satisfies(request ->
                assertThat(request.metadata().header("x-tenant")).containsExactly("acme", "globex"));
    }

    @Test
    @DisplayName("a value that would not arrive unchanged is refused while its sender can be told")
    void aValueThatCannotBeForwardedIsRefusedBeforeTheQueue() {
        var pipeline = pipeline(toDestination(OtlpProtocol.GRPC).forwardHeaders("x-tenant").build());

        assertThat(submit(pipeline, "são-paulo")).isInstanceOfSatisfying(DeliveryResult.Rejected.class, refusal ->
                assertThat(refusal.disposition()).isEqualTo(Disposition.PERMANENT));

        assertThat(pipeline.flush(BUDGET).toCompletableFuture().join().isSuccess()).isTrue();
        assertThat(requests).isEmpty();
    }

    private static Pipeline<TracesData> pipeline(OtlpExporterConfig exporter) {
        var pipeline = cleanup.client(Pipeline.builder(TRACES).to(new OtlpExporterFactory(), exporter).build());
        pipeline.start();
        return pipeline;
    }

    private static DeliveryResult submit(Pipeline<TracesData> pipeline, String... tenant) {
        var client = new ClientMetadata(Optional.empty(), Map.of("x-tenant", List.of(tenant)));
        return pipeline.submit(span("work"), ConsumeContext.of(client, Deadline.never())).toCompletableFuture().join();
    }
}
