package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.LOGS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.HistogramPoint;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.opentelemetry.OpenTelemetryGatewayMetrics;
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
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import java.time.Clock;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// A gateway's own metrics on the whole way an application sends them: from the receiver and the exporter
/// through the OpenTelemetry SDK, and over OTLP to the backend that also gets the telemetry.
@Timeout(60)
class GatewayMetricsTest {

    @DisplayName("the backend receives what the gateway received, refused and exported")
    @ParameterizedTest(name = "{0}")
    @EnumSource(OtlpProtocol.class)
    void gatewayMetricsReachTheBackend(OtlpProtocol protocol) {
        var gatewayMetrics = new AtomicReference<MetricsData>();
        var backend = OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder().protocols(protocol).ephemeralPort().build())
                .route(TRACES, (context, traces) ->
                        DeliveryResult.acceptedStage(new Provenance(id("backend"), ComponentKind.EXPORTER, TRACES)))
                .route(METRICS, (context, metrics) -> {
                    gatewayMetrics.set(metrics.data());
                    return DeliveryResult.acceptedStage(new Provenance(id("backend"), ComponentKind.EXPORTER, METRICS));
                })
                .build();

        try (backend) {
            backend.start();
            var builder = Gateway.builder();
            var in = builder.receiver(id("otlp/in"), new OtlpReceiverFactory(),
                    OtlpReceiverConfig.builder().protocols(protocol).ephemeralPort().build());
            var out = builder.exporter(id("otlp/out"), new OtlpExporterFactory(), toward(protocol, backend.port()));
            // Logs have no pipeline, so the gateway refuses them.
            builder.pipeline(PipelineId.of(TRACES), p -> p.from(in).to(out));

            try (var ownMetrics = Pipeline.builder(METRICS)
                    .to(new OtlpExporterFactory(), toward(protocol, backend.port()))
                    .build()) {
                ownMetrics.start();
                // Closing the gateway drains its queue, and closing the provider then exports the last values.
                try (var meterProvider = SdkMeterProvider.builder()
                                .registerMetricReader(PeriodicMetricReader.create(SdkExporters.metrics(ownMetrics)))
                                .build();
                        var gateway = builder.build(new ComponentContext(
                                OpenTelemetryGatewayMetrics.create(meterProvider), Clock.systemUTC()))) {
                    gateway.start();
                    sendThreeSpansAndTwoLogRecords(protocol, gateway.boundPort(id("otlp/in")).orElseThrow());
                }
            }
        }

        var metrics = gatewayMetrics.get();
        assertThat(counted(metrics, "otlp4j.receiver.request.items")).isEqualTo(Map.of(
                series("otlp/in", "traces", "accepted"), 3L,
                series("otlp/in", "logs", "retryable"), 2L));
        assertThat(counted(metrics, "otlp4j.exporter.export.items")).isEqualTo(Map.of(
                series("otlp/out", "traces", "accepted"), 3L));
        assertThat(timed(metrics, "otlp4j.receiver.request.duration")).isEqualTo(Map.of(
                series("otlp/in", "traces", "accepted"), 1L,
                series("otlp/in", "logs", "retryable"), 1L));
        assertThat(timed(metrics, "otlp4j.exporter.export.duration")).isEqualTo(Map.of(
                series("otlp/out", "traces", "accepted"), 1L));
    }

    private static void sendThreeSpansAndTwoLogRecords(OtlpProtocol protocol, int port) {
        var config = toward(protocol, port).toBuilder()
                .retryPolicy(new RetryPolicy(1, BackoffPolicy.defaults(), true))
                .build();
        try (var sender = OtlpExporter.builder().config(config).build().start()) {
            assertThat(sender.export(TRACES, Fixtures.traceData(
                            Fixtures.span("a", Span.Kind.SERVER),
                            Fixtures.span("b", Span.Kind.SERVER),
                            Fixtures.span("c", Span.Kind.SERVER)))
                    .toCompletableFuture().join()).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(sender.export(LOGS, Fixtures.logsData(
                            Fixtures.logRecord("one", LogRecord.Severity.INFO),
                            Fixtures.logRecord("two", LogRecord.Severity.INFO)))
                    .toCompletableFuture().join()).isInstanceOf(DeliveryResult.Rejected.class);
        }
    }

    private static OtlpExporterConfig toward(OtlpProtocol protocol, int port) {
        return OtlpExporterConfig.builder().protocol(protocol).endpoint("127.0.0.1", port).build();
    }

    private static ComponentId id(String id) {
        return ComponentId.parse(id);
    }

    private static Attributes series(String component, String signal, String outcome) {
        return Attributes.of(Map.of(
                "otlp4j.component", AttributeValue.of(component),
                "otlp4j.signal", AttributeValue.of(signal),
                "otlp4j.outcome", AttributeValue.of(outcome)));
    }

    /// The value of each series of a counter.
    private static Map<Attributes, Long> counted(MetricsData metrics, String name) {
        var sum = (Metric.Sum) metric(metrics, name).data();
        return sum.points().stream().collect(Collectors.toMap(
                NumberPoint::attributes, point -> ((NumberPoint.LongValue) point.value()).value()));
    }

    /// The number of durations in each series of a histogram.
    private static Map<Attributes, Long> timed(MetricsData metrics, String name) {
        var histogram = (Metric.Histogram) metric(metrics, name).data();
        return histogram.points().stream().collect(Collectors.toMap(
                HistogramPoint::attributes, HistogramPoint::count));
    }

    private static Metric metric(MetricsData metrics, String name) {
        return metrics.metrics().stream().filter(metric -> metric.name().equals(name)).findFirst().orElseThrow();
    }
}
