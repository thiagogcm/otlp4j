package dev.nthings.otlp4j.samples;

import dev.nthings.otlp4j.components.connector.SpanMetrics;
import dev.nthings.otlp4j.components.routing.Match;
import dev.nthings.otlp4j.components.routing.ResourceFilter;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayBuilder;
import dev.nthings.otlp4j.service.ReceiverHandle;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpReceiver;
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
        var backend = Gateway.builder();
        var backendIn = backend.receiver(OtlpReceiver.grpc().withAnyPort());
        backend.traces().from(backendIn).to("capture", arrivedTraces::set);
        backend.metrics().from(backendIn).to("capture", batch -> arrivedMetrics.addAll(batch.metrics()));

        // The gateway closes first, and delivers what is still in its queues.
        try (var runningBackend = backend.start()) {
            var gateway = Gateway.builder();
            var gatewayIn = gateway.receiver(OtlpReceiver.grpc().withAnyPort());
            wire(gateway, gatewayIn, toLocalhost(runningBackend.port(backendIn)));
            try (var runningGateway = gateway.start()) {
                send(sampleTraces(), toLocalhost(runningGateway.port(gatewayIn)));
            }
        }
        var traces = arrivedTraces.get();
        return new Result(
                traces.spanCount(),
                countCalls(arrivedMetrics),
                traces.resourceSpans().getFirst().resource().attributes().getString(ENVIRONMENT),
                traces.spans().getFirst().attributes().getString(ENDUSER_ID));
    }

    private static void send(TracesData traces, OtlpExporter destination) throws InterruptedException {
        try (var client = destination.open()) {
            // A failure on the wire is a rejected result, not an exception.
            if (client.export(traces) instanceof DeliveryResult.Rejected rejected) {
                throw new IllegalStateException("the gateway rejected the request: " + rejected.message());
            }
        }
    }

    private static void wire(GatewayBuilder gateway, ReceiverHandle in, OtlpExporter backend) {
        var out = gateway.exporter(backend);
        var spanMetrics = gateway.connector(SpanMetrics.defaults());

        gateway.traces()
                .from(in)
                .via(ResourceFilter.drop(Match.resourceAttribute(SERVICE_NAME, MONITOR_SERVICE)))
                .map(traces -> traces.mapResources(resource -> resource.withAttribute(ENVIRONMENT, "demo")))
                .map(OtlpE2eDemo::maskUserIds)
                .map(traces -> traces.filterSpans(span -> span.kind() == Span.Kind.SERVER))
                .filter(traces -> !traces.isEmpty())
                .to(out, spanMetrics);
        gateway.metrics().from(spanMetrics).to(out);
    }

    private static OtlpExporter toLocalhost(int port) {
        return OtlpExporter.grpc("http://localhost:" + port);
    }

    private static TracesData maskUserIds(TracesData traces) {
        return traces.mapSpans(span -> span.mapAttributes(attributes -> attributes.replace(ENDUSER_ID, "***")));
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
        var scope = InstrumentationScope.of("otlp4j-demo", "1.0.0");
        return new TracesData.ResourceSpans(
                Resource.ofService(serviceName), "", List.of(new TracesData.ScopeSpans(scope, "", List.of(spans))));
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
