package dev.nthings.otlp4j.samples;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.LOGS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.PROFILES;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;

import dev.nthings.otlp4j.components.connector.SpanMetricsConnectorConfig;
import dev.nthings.otlp4j.components.connector.SpanMetricsConnectorFactory;
import dev.nthings.otlp4j.components.routing.FilterConfig;
import dev.nthings.otlp4j.components.routing.FilterProcessorFactory;
import dev.nthings.otlp4j.components.routing.MatchRule;
import dev.nthings.otlp4j.components.routing.MatchSpec;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayMetrics;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayTracing;
import dev.nthings.otlp4j.opentelemetry.SdkExporters;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayRuntime;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpExporterFactory;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpReceiverFactory;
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

    private static final ComponentId IN = ComponentId.parse("otlp/in");
    private static final Duration REPORT_INTERVAL = Duration.ofSeconds(10);

    /// What the gateway's own metrics and spans are attributed to.
    private static final io.opentelemetry.sdk.resources.Resource GATEWAY_SERVICE =
            io.opentelemetry.sdk.resources.Resource.create(io.opentelemetry.api.common.Attributes.of(
                    AttributeKey.stringKey("service.name"), "otlp4j-gateway"));

    private CollectorDemo() {
    }

    public static void main(String[] args) throws Exception {
        var ordersPerSecond = Integer.parseInt(System.getenv().getOrDefault("DEMO_ORDERS_PER_SECOND", "5"));
        var collector = OtlpExporterConfig.builder().fromEnvironment().build();
        // Other containers and the host send to this port too, so it listens on every interface.
        var receiver = OtlpReceiverConfig.builder().bindHost("0.0.0.0").build();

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
        try (var ownMetrics = Pipeline.builder(METRICS).to(new OtlpExporterFactory(), collector).build();
                var ownSpans = Pipeline.builder(TRACES).to(new OtlpExporterFactory(), collector).build()) {
            ownMetrics.start();
            ownSpans.start();
            try (var meterProvider = SdkMeterProvider.builder()
                            .addResource(GATEWAY_SERVICE)
                            .registerMetricReader(PeriodicMetricReader.builder(SdkExporters.metrics(ownMetrics))
                                    .setInterval(REPORT_INTERVAL)
                                    .build())
                            .build();
                    var tracerProvider = SdkTracerProvider.builder()
                            .addResource(GATEWAY_SERVICE)
                            .addSpanProcessor(BatchSpanProcessor.builder(SdkExporters.spans(ownSpans)).build())
                            .build();
                    var gateway = gateway(receiver, collector, ComponentContext.defaults()
                            .withMetrics(OpenTelemetryGatewayMetrics.create(meterProvider))
                            .withTracing(OpenTelemetryGatewayTracing.create(tracerProvider)))) {
                gateway.start();
                log.info("Gateway receives OTLP/gRPC on port {} and exports to {}:{}.",
                        gateway.boundPort(IN).orElseThrow(), collector.host(), collector.port());
                sendTraffic(gateway.boundPort(IN).orElseThrow(), ordersPerSecond, stop);
            }
        } finally {
            stopped.countDown();
        }
    }

    /// Builds the gateway graph.
    static GatewayRuntime gateway(
            OtlpReceiverConfig receiver, OtlpExporterConfig collector, ComponentContext context) {
        var graph = Gateway.builder();
        var in = graph.receiver(IN, new OtlpReceiverFactory(), receiver);
        var out = graph.exporter(ComponentId.parse("otlp/collector"), new OtlpExporterFactory(), collector);

        var dropMonitor = graph.processor(ComponentId.parse("drop-monitor"), new FilterProcessorFactory(),
                new FilterConfig(MatchSpec.all(), MatchSpec.of(MatchRule.builder()
                        .resourceAttribute("service.name", ShopTraffic.MONITOR_SERVICE)
                        .build())));
        var maskUsers = graph.processor(ComponentId.parse("mask-users"),
                ProcessorFactory.map("mask-users", TRACES, CollectorDemo::maskUsers));
        var tagTraces = graph.processor(ComponentId.parse("tag-traces"),
                ProcessorFactory.map("tag", TRACES, traces -> traces.mapResources(CollectorDemo::tag)));
        var tagMetrics = graph.processor(ComponentId.parse("tag-metrics"),
                ProcessorFactory.map("tag", METRICS, metrics -> metrics.mapResources(CollectorDemo::tag)));
        var tagLogs = graph.processor(ComponentId.parse("tag-logs"),
                ProcessorFactory.map("tag", LOGS, logs -> logs.mapResources(CollectorDemo::tag)));
        var tagProfiles = graph.processor(ComponentId.parse("tag-profiles"),
                ProcessorFactory.map("tag", PROFILES, profiles -> profiles.mapResources(CollectorDemo::tag)));

        var spanMetrics = graph.connector(ComponentId.parse("span_metrics"), new SpanMetricsConnectorFactory(),
                SpanMetricsConnectorConfig.builder().interval(REPORT_INTERVAL).build());

        graph.pipeline(PipelineId.of(TRACES),
                path -> path.from(in).via(dropMonitor, maskUsers, tagTraces).to(out, spanMetrics));
        graph.pipeline(PipelineId.of(METRICS), path -> path.from(in, spanMetrics).via(tagMetrics).to(out));
        graph.pipeline(PipelineId.of(LOGS), path -> path.from(in).via(tagLogs).to(out));
        graph.pipeline(PipelineId.of(PROFILES), path -> path.from(in).via(tagProfiles).to(out));
        return graph.build(context);
    }

    /// Sends orders at a steady rate until `stop`, with one probe a second and a report of the metrics
    /// and a profile every ten seconds. The last report follows the last order.
    private static void sendTraffic(int port, int ordersPerSecond, CountDownLatch stop) throws InterruptedException {
        var traffic = new ShopTraffic(new Random());
        // Without a queue the result of each export is the gateway's answer.
        var toGateway = OtlpExporterConfig.builder().endpoint("localhost", port).noQueue().build();
        try (var client = OtlpExporter.builder().config(toGateway).build()) {
            client.start();
            var reportEvery = REPORT_INTERVAL.toSeconds() * ordersPerSecond;
            var pause = TimeUnit.SECONDS.toNanos(1) / ordersPerSecond;
            var next = System.nanoTime();
            long sent = 0;
            while (!stop.await(next - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                next += pause;
                sent++;
                var order = traffic.order();
                send(client, TRACES, order.traces());
                send(client, LOGS, order.logs());
                if (sent % ordersPerSecond == 0) {
                    send(client, TRACES, traffic.probe());
                }
                if (sent % reportEvery == 0) {
                    send(client, METRICS, traffic.metrics());
                    send(client, PROFILES, traffic.profile());
                    log.info("Sent {} orders.", sent);
                }
            }
            send(client, METRICS, traffic.metrics());
            log.info("Stopping after {} orders.", sent);
        }
    }

    private static <T> void send(OtlpExporter client, SignalDescriptor<T> signal, T batch) {
        // A failure on the wire is a rejected result, not an exception.
        if (client.export(signal, batch).toCompletableFuture().join() instanceof DeliveryResult.Rejected rejected) {
            log.warn("The gateway rejected {}: {}", signal, rejected.message());
        }
    }

    private static TracesData maskUsers(TracesData traces) {
        return traces.mapSpans(span -> span.attributes().contains(ShopTraffic.ENDUSER_ID)
                ? span.toBuilder().attributes(span.attributes().with(ShopTraffic.ENDUSER_ID, "***")).build()
                : span);
    }

    private static Resource tag(Resource resource) {
        return resource.withAttribute("deployment.environment.name", AttributeValue.of("demo"));
    }
}
