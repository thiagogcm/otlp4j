package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayTracing;
import dev.nthings.otlp4j.opentelemetry.SdkExporters;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import dev.nthings.otlp4j.transport.OtlpServer;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import java.time.Duration;
import java.util.List;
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
        relay(protocol, OtlpExporter::withoutQueue, SPAN_OF_SENDER_A);

        var received = gatewaySpans("receive traces").getFirst();
        assertThat(received.traceId()).hasToString("a".repeat(32));
        assertThat(received.parentSpanId()).hasToString("a".repeat(16));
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
        var queue = QueuePolicy.defaults().withBatch(BatchPolicy.defaults().withFlushTimeout(Duration.ofHours(1)));

        relay(protocol, exporter -> exporter.withQueue(queue), SPAN_OF_SENDER_A, SPAN_OF_SENDER_B);

        var received = gatewaySpans("receive traces");
        assertThat(received).extracting(Span::traceId)
                .containsExactly(TraceId.of("a".repeat(32)), TraceId.of("b".repeat(32)));

        assertThat(gatewaySpans("export traces")).singleElement().satisfies(exported -> {
            assertThat(exported.parentSpanId()).isEqualTo(SpanId.NONE);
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
            OtlpProtocol protocol, UnaryOperator<OtlpExporter> queueing, String... senders) throws InterruptedException {
        var retryAtOnce = new RetryPolicy(
                2, new BackoffPolicy(Duration.ofMillis(1), 1, 0, Duration.ofMillis(1)), true);
        // Closing the gateway drains its queue, and closing the provider then exports the last spans.
        try (var backend = backend(protocol);
                var ownSpans = Pipeline.traces().to(toward(protocol, backend.port())).start();
                var tracerProvider = SdkTracerProvider.builder()
                        .addSpanProcessor(BatchSpanProcessor.builder(SdkExporters.spans(ownSpans)).build())
                        .build()) {
            var builder = Gateway.builder().reportSpans(OpenTelemetryGatewayTracing.create(tracerProvider));
            var in = builder.receiver("in", OtlpReceiver.of(protocol).withAnyPort());
            builder.traces().from(in)
                    .to("out", queueing.apply(toward(protocol, backend.port()).withRetry(retryAtOnce)));
            try (var gateway = builder.start()) {
                for (var sender : senders) {
                    send(protocol, gateway.port(in), sender);
                }
            }
        }
    }

    private OtlpServer backend(OtlpProtocol protocol) {
        var accepts = new AtomicBoolean();
        return OtlpReceiver.of(protocol).withAnyPort().open(SignalConsumers.of(TRACES, (context, traces) -> {
            var spans = traces.data().spans();
            if (spans.stream().noneMatch(span -> span.name().equals("work"))) {
                gatewaySpans.addAll(spans);
                return DeliveryResult.accepted();
            }
            arrivedWith.addAll(context.metadata().header("traceparent"));
            return accepts.getAndSet(true) ? DeliveryResult.accepted() : DeliveryResult.retryable("not yet");
        }));
    }

    private static void send(OtlpProtocol protocol, int port, String traceparent) throws InterruptedException {
        try (var sender = toward(protocol, port).withHeader("traceparent", traceparent).open()) {
            assertThat(sender.export(Fixtures.traceData(Fixtures.span("work", Span.Kind.INTERNAL))))
                    .isInstanceOf(DeliveryResult.Accepted.class);
        }
    }

    private List<Span> gatewaySpans(String name) {
        return gatewaySpans.stream().filter(span -> span.name().equals(name)).toList();
    }

    private static String traceparent(Span span) {
        return "00-%s-%s-%02x".formatted(span.traceId(), span.spanId(), span.flags() & 0xff);
    }

    private static OtlpExporter toward(OtlpProtocol protocol, int port) {
        return OtlpExporter.of(protocol).withEndpoint("http://127.0.0.1:" + port);
    }
}
