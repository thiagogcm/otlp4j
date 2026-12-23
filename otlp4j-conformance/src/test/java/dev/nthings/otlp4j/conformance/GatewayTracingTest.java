package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayTracing;
import dev.nthings.otlp4j.opentelemetry.SdkExporters;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpExporterFactory;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpReceiverFactory;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// A gateway's own spans on the whole way an application sends them, and how they connect the senders of the
/// telemetry with its destination.
@Timeout(60)
class GatewayTracingTest {

    private static final String SPAN_OF_SENDER_A = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-aaaaaaaaaaaaaaaa-01";
    private static final String SPAN_OF_SENDER_B = "00-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-bbbbbbbbbbbbbbbb-01";

    /// The trace of each request that carried the senders' telemetry to the backend.
    private final List<String> arrivedWith = new CopyOnWriteArrayList<>();
    private final List<Span> gatewaySpans = new CopyOnWriteArrayList<>();

    @DisplayName("without a queue the trace of the sender goes on through the gateway to the destination")
    @ParameterizedTest(name = "{0}")
    @EnumSource(OtlpProtocol.class)
    void aRequestStaysInTheTraceOfItsSender(OtlpProtocol protocol) throws InterruptedException {
        relay(protocol, OtlpExporterConfig.Builder::noQueue, SPAN_OF_SENDER_A);

        var received = gatewaySpans("receive traces").getFirst();
        assertThat(received.traceId()).isEqualTo("a".repeat(32));
        assertThat(received.parentSpanId()).isEqualTo("a".repeat(16));
        assertThat(received.kind()).isEqualTo(Span.Kind.SERVER);
        assertThat(received.attributes().getString("otlp4j.component")).isEqualTo("otlp/in");
        assertThat(received.attributes().getString("otlp4j.outcome")).isEqualTo("accepted");

        var exported = gatewaySpans("export traces").getFirst();
        assertThat(exported.traceId()).isEqualTo(received.traceId());
        assertThat(exported.parentSpanId()).isEqualTo(received.spanId());
        assertThat(exported.kind()).isEqualTo(Span.Kind.CLIENT);
        assertThat(exported.events()).extracting(Span.Event::name).containsExactly("retry");
        assertThat(arrivedWith).containsExactly(traceparent(exported), traceparent(exported));
    }

    @DisplayName("a batch from the queue has a trace of its own that links to the request of each sender")
    @ParameterizedTest(name = "{0}")
    @EnumSource(OtlpProtocol.class)
    void aBatchLinksToTheRequestsItMerges(OtlpProtocol protocol) throws InterruptedException {
        // The batch fills until the gateway closes.
        var queue = new DeliveryQueuePolicy(1 << 20, 1, OverflowPolicy.FAIL,
                new BatchPolicy(1 << 20, 1 << 20, Duration.ofHours(1), List.of()), null);

        relay(protocol, exporter -> exporter.queue(queue), SPAN_OF_SENDER_A, SPAN_OF_SENDER_B);

        var received = gatewaySpans("receive traces");
        assertThat(received).extracting(Span::traceId).containsExactly("a".repeat(32), "b".repeat(32));

        assertThat(gatewaySpans("export traces")).singleElement().satisfies(exported -> {
            assertThat(exported.parentSpanId()).isEmpty();
            assertThat(exported.links()).extracting(Span.Link::spanId)
                    .containsExactly(received.get(0).spanId(), received.get(1).spanId());
            assertThat(arrivedWith).containsOnly(traceparent(exported));
        });
    }

    /// Sends one span for each of `senders` through a gateway to a backend that refuses the first request.
    ///
    /// @param queueing configures the queue of the gateway's exporter
    /// @param senders  the `traceparent` of each request
    private void relay(
            OtlpProtocol protocol, UnaryOperator<OtlpExporterConfig.Builder> queueing, String... senders) throws InterruptedException {
        try (var backend = backend(protocol).start();
                var ownSpans = Pipeline.builder(TRACES)
                        .to(new OtlpExporterFactory(), toward(protocol, backend.port()).build())
                        .build()) {
            ownSpans.start();
            var builder = Gateway.builder();
            var in = builder.receiver(id("otlp/in"), new OtlpReceiverFactory(), ephemeral(protocol));
            var retryAtOnce = new RetryPolicy(
                    2, new BackoffPolicy(Duration.ofMillis(1), 1, 0, Duration.ofMillis(1)), true);
            var out = builder.exporter(id("otlp/out"), new OtlpExporterFactory(),
                    queueing.apply(toward(protocol, backend.port()).retryPolicy(retryAtOnce)).build());
            builder.pipeline(PipelineId.of(TRACES), path -> path.from(in).to(out));

            // Closing the gateway drains its queue, and closing the provider then exports the last spans.
            try (var tracerProvider = SdkTracerProvider.builder()
                            .addSpanProcessor(BatchSpanProcessor.builder(SdkExporters.spans(ownSpans)).build())
                            .build();
                    var gateway = builder.build(ComponentContext.defaults()
                            .withTracing(OpenTelemetryGatewayTracing.create(tracerProvider)))) {
                gateway.start();
                for (var sender : senders) {
                    send(protocol, gateway.boundPort(id("otlp/in")).orElseThrow(), sender);
                }
            }
        }
    }

    private OtlpReceiver backend(OtlpProtocol protocol) {
        var accepts = new AtomicBoolean();
        var provenance = new Provenance(id("backend"), ComponentKind.EXPORTER, TRACES);
        return OtlpReceiver.builder()
                .config(ephemeral(protocol))
                .route(TRACES, (context, traces) -> {
                    var spans = traces.data().spans();
                    if (spans.stream().noneMatch(span -> span.name().equals("work"))) {
                        gatewaySpans.addAll(spans);
                        return DeliveryResult.accepted(provenance);
                    }
                    arrivedWith.addAll(context.metadata().header("traceparent"));
                    return accepts.getAndSet(true)
                            ? DeliveryResult.accepted(provenance)
                            : DeliveryResult.retryable("not yet", null, provenance);
                })
                .build();
    }

    private static void send(OtlpProtocol protocol, int port, String traceparent) throws InterruptedException {
        var config = toward(protocol, port).addHeader("traceparent", traceparent).build();
        try (var sender = OtlpExporter.builder().config(config).build().start()) {
            assertThat(sender.export(TRACES, Fixtures.traceData(Fixtures.span("work", Span.Kind.INTERNAL)))).isInstanceOf(DeliveryResult.Accepted.class);
        }
    }

    private List<Span> gatewaySpans(String name) {
        return gatewaySpans.stream().filter(span -> span.name().equals(name)).toList();
    }

    private static String traceparent(Span span) {
        return "00-%s-%s-%02x".formatted(span.traceId(), span.spanId(), span.flags() & 0xff);
    }

    private static OtlpReceiverConfig ephemeral(OtlpProtocol protocol) {
        return OtlpReceiverConfig.builder().protocol(protocol).ephemeralPort().build();
    }

    private static OtlpExporterConfig.Builder toward(OtlpProtocol protocol, int port) {
        return OtlpExporterConfig.builder().protocol(protocol).endpoint("127.0.0.1", port);
    }

    private static ComponentId id(String id) {
        return ComponentId.parse(id);
    }
}
