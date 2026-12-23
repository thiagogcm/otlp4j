package dev.nthings.otlp4j.samples;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;

import dev.nthings.otlp4j.components.connector.SpanMetricsConnectorFactory;
import dev.nthings.otlp4j.components.routing.FilterConfig;
import dev.nthings.otlp4j.components.routing.FilterProcessorFactory;
import dev.nthings.otlp4j.components.routing.MatchRule;
import dev.nthings.otlp4j.components.routing.MatchSpec;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayRuntime;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpExporterFactory;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpReceiverFactory;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// A client, a gateway, and a backend that talk OTLP/gRPC to each other.
///
/// The client sends one request with spans of two services. The gateway drops one of the services, adds an
/// attribute to the resource, masks user ids, and keeps the `SERVER` spans. It forwards those, along with the
/// metrics that it derives from them.
public final class OtlpE2eDemo {

    private static final Logger log = LoggerFactory.getLogger(OtlpE2eDemo.class);

    private static final String ENDUSER_ID = "enduser.id";
    private static final String ENVIRONMENT = "deployment.environment";
    private static final String SERVICE_NAME = "service.name";
    private static final String MONITOR_SERVICE = "synthetic-monitor";

    private static final ComponentId IN = ComponentId.parse("in");

    private OtlpE2eDemo() {
    }

    /// What reached the backend.
    public record Result(
            int spansAtBackend, long derivedCalls, String enrichedEnvironment, String redactedEnduserId) {
    }

    public static void main(String[] args) throws InterruptedException {
        var result = run();
        log.info("The client sent 5 spans of checkout, 3 of them SERVER spans, and 2 of {}.", MONITOR_SERVICE);
        log.info("The backend received {} spans (expected 3) and metrics that count {} calls (expected 3).",
                result.spansAtBackend(), result.derivedCalls());
        log.info("The gateway set {}={} and {}={}.",
                ENVIRONMENT, result.enrichedEnvironment(), ENDUSER_ID, result.redactedEnduserId());
    }

    /// Sends one request through the gateway and returns what reached the backend.
    public static Result run() throws InterruptedException {
        var arrivedTraces = new AtomicReference<TracesData>();
        var arrivedMetrics = new CopyOnWriteArrayList<Metric>();
        // The gateway closes first, and delivers what is still in its queues.
        try (var backend = buildBackend(arrivedTraces, arrivedMetrics)) {
            backend.start();
            try (var gateway = buildGateway(port(backend))) {
                gateway.start();
                send(sampleTraces(), port(gateway));
            }
        }
        var traces = arrivedTraces.get();
        return new Result(
                traces.spanCount(),
                countCalls(arrivedMetrics),
                traces.resourceSpans().getFirst().resource().attributes().getString(ENVIRONMENT),
                traces.spans().getFirst().attributes().getString(ENDUSER_ID));
    }

    private static void send(TracesData traces, int port) throws InterruptedException {
        try (var client = OtlpExporter.builder().config(toLocalhost(port)).build()) {
            client.start();
            // A failure on the wire is a rejected result, not an exception.
            if (client.export(TRACES, traces) instanceof DeliveryResult.Rejected rejected) {
                throw new IllegalStateException("the gateway rejected the request: " + rejected.message());
            }
        }
    }

    /// Builds a gateway that keeps the traces and metrics it receives.
    private static GatewayRuntime buildBackend(AtomicReference<TracesData> traces, List<Metric> metrics) {
        var capture = ExporterFactory.of("capture", (_, payload, provenance) -> {
            switch (payload.data()) {
                case TracesData batch -> traces.set(batch);
                case MetricsData batch -> metrics.addAll(batch.metrics());
                default -> throw new IllegalStateException("no pipeline carries " + payload.data());
            }
            return DeliveryResult.accepted(provenance);
        });
        var graph = Gateway.builder();
        var in = graph.receiver(IN, new OtlpReceiverFactory(), onFreePort());
        var out = graph.exporter(ComponentId.parse("capture"), capture);
        graph.pipeline(PipelineId.of(TRACES), path -> path.from(in).to(out));
        graph.pipeline(PipelineId.of(METRICS), path -> path.from(in).to(out));
        return graph.build();
    }

    private static GatewayRuntime buildGateway(int backendPort) {
        var graph = Gateway.builder();
        var in = graph.receiver(IN, new OtlpReceiverFactory(), onFreePort());
        var dropMonitor = graph.processor(ComponentId.parse("drop-monitor"), new FilterProcessorFactory(),
                new FilterConfig(MatchSpec.all(), MatchSpec.of(MatchRule.builder()
                        .resourceAttribute(SERVICE_NAME, MONITOR_SERVICE)
                        .build())));
        var enrich = graph.processor(ComponentId.parse("enrich"),
                ProcessorFactory.map("enrich", TRACES, OtlpE2eDemo::addEnvironment));
        var redact = graph.processor(ComponentId.parse("redact"),
                ProcessorFactory.map("redact", TRACES, OtlpE2eDemo::maskUserIds));
        var keepServerSpans = graph.processor(ComponentId.parse("server-spans"),
                ProcessorFactory.map("server-spans", TRACES,
                        traces -> traces.filterSpans(span -> span.kind() == Span.Kind.SERVER)));
        var dropEmpty = graph.processor(ComponentId.parse("drop-empty"),
                ProcessorFactory.filter("drop-empty", TRACES, traces -> traces.spanCount() > 0));
        var spanMetrics = graph.connector(ComponentId.parse("span_metrics"), new SpanMetricsConnectorFactory());
        var out = graph.exporter(ComponentId.parse("out"), new OtlpExporterFactory(), toLocalhost(backendPort));

        graph.pipeline(PipelineId.of(TRACES), path -> path
                .from(in)
                .via(dropMonitor, enrich, redact, keepServerSpans, dropEmpty)
                .to(out, spanMetrics));
        graph.pipeline(PipelineId.of(METRICS), path -> path.from(spanMetrics).to(out));
        return graph.build();
    }

    private static OtlpReceiverConfig onFreePort() {
        return OtlpReceiverConfig.defaults().withEphemeralPort();
    }

    private static OtlpExporterConfig toLocalhost(int port) {
        return OtlpExporterConfig.builder().endpoint("localhost", port).build();
    }

    private static int port(GatewayRuntime gateway) {
        return gateway.boundPort(IN).orElseThrow();
    }

    private static TracesData addEnvironment(TracesData traces) {
        return traces.mapResources(
                resource -> resource.withAttribute(ENVIRONMENT, AttributeValue.of("demo")));
    }

    private static TracesData maskUserIds(TracesData traces) {
        return traces.mapSpans(span -> span.attributes().contains(ENDUSER_ID)
                ? span.toBuilder().attributes(span.attributes().with(ENDUSER_ID, "***")).build()
                : span);
    }

    /// The calls of all operations. The gateway reports them once, when it shuts down.
    private static long countCalls(List<Metric> metrics) {
        return metrics.stream()
                .filter(metric -> metric.name().equals("traces.span.metrics.calls"))
                .flatMap(metric -> ((Metric.Sum) metric.data()).points().stream())
                .mapToLong(point -> ((NumberPoint.LongValue) point.value()).value())
                .sum();
    }

    private static TracesData sampleTraces() {
        return new TracesData(List.of(
                resourceSpans("checkout",
                        span("GET /cart", Span.Kind.SERVER),
                        span("GET /checkout", Span.Kind.SERVER),
                        span("POST /pay", Span.Kind.SERVER),
                        span("db.query", Span.Kind.INTERNAL),
                        span("cache.lookup", Span.Kind.INTERNAL)),
                resourceSpans(MONITOR_SERVICE,
                        span("GET /health", Span.Kind.SERVER),
                        span("GET /ready", Span.Kind.SERVER))));
    }

    private static TracesData.ResourceSpans resourceSpans(String serviceName, Span... spans) {
        var resource = Resource.of(Attributes.builder().put(SERVICE_NAME, serviceName).build());
        var scope = InstrumentationScope.of("otlp4j-demo", "1.0.0");
        return new TracesData.ResourceSpans(
                resource, "", List.of(new TracesData.ScopeSpans(scope, "", List.of(spans))));
    }

    private static Span span(String name, Span.Kind kind) {
        return Span.builder()
                .traceId("0102030405060708090a0b0c0d0e0f10")
                .spanId("0102030405060708")
                .name(name)
                .kind(kind)
                .startEpochNanos(1_000L)
                .endEpochNanos(2_000L)
                .attributes(Attributes.builder().put(ENDUSER_ID, "alice@example.com").build())
                .build();
    }
}
