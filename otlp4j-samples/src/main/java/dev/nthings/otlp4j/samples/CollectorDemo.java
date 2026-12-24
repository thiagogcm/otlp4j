package dev.nthings.otlp4j.samples;

import dev.nthings.otlp4j.components.connector.SpanMetrics;
import dev.nthings.otlp4j.components.routing.Match;
import dev.nthings.otlp4j.components.routing.ResourceFilter;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayMetrics;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayTracing;
import dev.nthings.otlp4j.opentelemetry.SdkExporters;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayBuilder;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.service.ReceiverHandle;
import dev.nthings.otlp4j.transport.OtlpClient;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// A gateway in front of an OpenTelemetry Collector, with live traffic of every signal.
///
/// A client sends the telemetry of a [ShopTraffic] to the gateway over OTLP/gRPC. The gateway drops the
/// monitor's probes, masks user ids, names the deployment environment, derives the rate, errors, and
/// duration of every operation from its spans, and exports to the Collector. It reports its own metrics
/// and spans there too, through pipelines of their own.
///
/// The standard `OTEL_EXPORTER_OTLP_*` variables select the Collector, and `DEMO_ORDERS_PER_SECOND` the
/// load (5 by default). The demo runs until the process is asked to stop, and then delivers what it
/// still holds.
public final class CollectorDemo {

    private static final Logger log = LoggerFactory.getLogger(CollectorDemo.class);

    private static final Duration REPORT_INTERVAL = Duration.ofSeconds(10);

    /// What the gateway's own metrics and spans are attributed to.
    private static final io.opentelemetry.sdk.resources.Resource GATEWAY_SERVICE =
            io.opentelemetry.sdk.resources.Resource.create(io.opentelemetry.api.common.Attributes.of(
                    AttributeKey.stringKey("service.name"), "otlp4j-gateway"));

    private CollectorDemo() {
    }

    public static void main(String[] args) throws Exception {
        var ordersPerSecond = Integer.parseInt(System.getenv().getOrDefault("DEMO_ORDERS_PER_SECOND", "5"));
        var collector = OtlpExporter.fromEnvironment();
        // Other containers and the host send to this port too, so it listens on every interface.
        var receiver = OtlpReceiver.grpc().withBindHost("0.0.0.0");

        var stop = new CountDownLatch(1);
        var stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stop.countDown();
            try {
                stopped.await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }));

        // Closing in reverse order drains the gateway before the last report of its metrics and spans, and
        // that report before the pipelines that carry it.
        try (var ownMetrics = Pipeline.metrics().to(collector).start();
                var ownSpans = Pipeline.traces().to(collector).start();
                var meterProvider = SdkMeterProvider.builder()
                        .addResource(GATEWAY_SERVICE)
                        .registerMetricReader(PeriodicMetricReader.builder(SdkExporters.metrics(ownMetrics))
                                .setInterval(REPORT_INTERVAL)
                                .build())
                        .build();
                var tracerProvider = SdkTracerProvider.builder()
                        .addResource(GATEWAY_SERVICE)
                        .addSpanProcessor(BatchSpanProcessor.builder(SdkExporters.spans(ownSpans)).build())
                        .build()) {
            var builder = Gateway.builder()
                    .reportMetrics(OpenTelemetryGatewayMetrics.create(meterProvider))
                    .reportSpans(OpenTelemetryGatewayTracing.create(tracerProvider));
            var in = builder.receiver(receiver);
            wire(builder, in, collector);
            try (var gateway = builder.start()) {
                log.info("Gateway receives OTLP/gRPC on port {} and exports to {}.",
                        gateway.port(in), collector.endpoint());
                sendTraffic(gateway.port(in), ordersPerSecond, stop);
            }
        } finally {
            stopped.countDown();
        }
    }

    /// Adds the pipelines between `in` and the Collector.
    static void wire(GatewayBuilder gateway, ReceiverHandle in, OtlpExporter collector) {
        var out = gateway.exporter("collector", collector);
        var spanMetrics = gateway.connector(SpanMetrics.defaults().withInterval(REPORT_INTERVAL));

        gateway.traces()
                .from(in)
                .via(ResourceFilter.drop(Match.resourceAttribute("service.name", ShopTraffic.MONITOR_SERVICE)))
                .map(CollectorDemo::maskUsers)
                .map(traces -> traces.mapResources(CollectorDemo::tag))
                .to(out, spanMetrics);
        gateway.metrics()
                .from(in, spanMetrics)
                .map(metrics -> metrics.mapResources(CollectorDemo::tag))
                .to(out);
        gateway.logs()
                .from(in)
                .map(logs -> logs.mapResources(CollectorDemo::tag))
                .to(out);
        gateway.profiles()
                .from(in)
                .map(profiles -> profiles.mapResources(CollectorDemo::tag))
                .to(out);
    }

    /// Sends orders at a steady rate until `stop`, with one probe a second and a report of the metrics
    /// and a profile every ten seconds. The last report follows the last order.
    private static void sendTraffic(int port, int ordersPerSecond, CountDownLatch stop) throws InterruptedException {
        var traffic = new ShopTraffic(new Random());
        try (var client = OtlpExporter.grpc("http://localhost:" + port).open()) {
            var reportEvery = REPORT_INTERVAL.toSeconds() * ordersPerSecond;
            var pause = TimeUnit.SECONDS.toNanos(1) / ordersPerSecond;
            var next = System.nanoTime();
            long sent = 0;
            while (!stop.await(next - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                next += pause;
                sent++;
                var order = traffic.order();
                send(client, order.traces());
                send(client, order.logs());
                if (sent % ordersPerSecond == 0) {
                    send(client, traffic.probe());
                }
                if (sent % reportEvery == 0) {
                    send(client, traffic.metrics());
                    send(client, traffic.profile());
                    log.info("Sent {} orders.", sent);
                }
            }
            send(client, traffic.metrics());
            log.info("Stopping after {} orders.", sent);
        }
    }

    private static void send(OtlpClient client, SignalData batch) throws InterruptedException {
        // A failure on the wire is a rejected result, not an exception.
        if (client.export(batch) instanceof DeliveryResult.Rejected rejected) {
            log.warn("The gateway rejected {}: {}", Signal.of(batch), rejected.message());
        }
    }

    private static TracesData maskUsers(TracesData traces) {
        return traces.mapSpans(span -> span.mapAttributes(
                attributes -> attributes.replace(ShopTraffic.ENDUSER_ID, "***")));
    }

    private static Resource tag(Resource resource) {
        return resource.withAttribute("deployment.environment.name", "demo");
    }
}
