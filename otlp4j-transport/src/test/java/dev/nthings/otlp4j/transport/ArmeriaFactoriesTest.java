package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.NetworkBound;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayRuntime;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/// The Armeria receiver and exporter factories, exercised through a real service graph runtime: a
/// `receiver -> exporter` graph forwarding to a plain recording receiver, with a wire request driven
/// into the graph receiver end to end.
@Timeout(60)
@DisplayName("Armeria graph factories")
class ArmeriaFactoriesTest {

    private static final ComponentId R = ComponentId.parse("otlp");
    private static final ComponentId E = ComponentId.parse("otlp");
    private static final PipelineId TRACES_PIPE = PipelineId.of(TRACES);

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @DisplayName("a gRPC receiver and exporter sharing an ID forward telemetry through distinct resources")
    @Test
    void grpcGraphRoundTrips() {
        var captured = new AtomicReference<TracesData>();
        var sink = cleanup.receiver(OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder()
                        .ephemeralPort()
                        .build())
                .route(TRACES, Consumers.record(TRACES, captured))
                .build()
                .start());

        var gw = Gateway.builder();
        var in = gw.receiver(R, new OtlpReceiverFactory(),
                OtlpReceiverConfig.defaults().withEphemeralPort());
        var out = gw.exporter(E, new OtlpExporterFactory(),
                OtlpExporterConfig.defaults()
                        .toBuilder().endpoint("localhost", sink.port()).build());
        gw.pipeline(TRACES_PIPE, p -> p.from(in).to(out));
        var runtime = cleanup.runtime(gw.build());
        runtime.start();

        var graphPort = graphPort(runtime);
        var sent = Fixtures.traceData(Fixtures.span("GET /cart", Span.Kind.SERVER));
        var wireClient = cleanup.client(
                OtlpExporter.builder()
                        .config(OtlpExporterConfig.builder()
                                .endpoint("localhost", graphPort)
                                .build())
                        .build()
                        .start());

        var result = wireClient.export(TRACES, sent).toCompletableFuture().join();

        // The graph exporter acknowledges on enqueue, so the sender's ack precedes the delivery.
        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(captured.get()).isEqualTo(sent));
    }

    @DisplayName("an HTTP receiver->exporter graph round-trips a wire request")
    @Test
    void httpGraphRoundTrips() {
        var captured = new AtomicReference<TracesData>();
        var sink = cleanup.receiver(OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder()
                        .protocols(OtlpProtocol.HTTP_PROTOBUF)
                        .ephemeralPort()
                        .build())
                .route(TRACES, Consumers.record(TRACES, captured))
                .build()
                .start());

        var gw = Gateway.builder();
        var in = gw.receiver(R, new OtlpReceiverFactory(),
                OtlpReceiverConfig.builder().protocols(OtlpProtocol.HTTP_PROTOBUF).build().withEphemeralPort());
        var out = gw.exporter(E, new OtlpExporterFactory(),
                OtlpExporterConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF).build()
                        .toBuilder().endpoint("localhost", sink.port()).build());
        gw.pipeline(TRACES_PIPE, p -> p.from(in).to(out));
        var runtime = cleanup.runtime(gw.build());
        runtime.start();

        var graphPort = graphPort(runtime);
        var sent = Fixtures.traceData(Fixtures.span("GET /cart", Span.Kind.SERVER));
        var wireClient = cleanup.client(
                OtlpExporter.builder()
                        .config(OtlpExporterConfig.builder()
                                .protocol(OtlpProtocol.HTTP_PROTOBUF)
                                .endpoint("localhost", graphPort)
                                .build())
                        .build()
                        .start());

        var result = wireClient.export(TRACES, sent).toCompletableFuture().join();

        // The graph exporter acknowledges on enqueue, so the sender's ack precedes the delivery.
        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(captured.get()).isEqualTo(sent));
    }

    private static int graphPort(GatewayRuntime runtime) {
        var receiver = (NetworkBound) runtime.component(ComponentKind.RECEIVER, R).orElseThrow();
        var port = receiver.port();
        assertThat(port).isPositive();
        return port;
    }
}
