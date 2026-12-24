package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.core.signal.Signal.METRICS;
import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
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
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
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
    void gatewayMetricsReachTheBackend(OtlpProtocol protocol) throws InterruptedException {
        var gatewayMetrics = new AtomicReference<MetricsData>();
        var backend = OtlpReceiver.of(protocol).withAnyPort().open(SignalConsumers.none()
                .with(TRACES, (_, _) -> DeliveryResult.accepted())
                .with(METRICS, (_, metrics) -> {
                    gatewayMetrics.set(metrics.data());
                    return DeliveryResult.accepted();
                }));

        // Closing the gateway drains its queue, and closing the provider then exports the last values.
        try (backend;
                var ownMetrics = Pipeline.metrics().to(toward(protocol, backend.port())).start();
                var meterProvider = SdkMeterProvider.builder()
                        .registerMetricReader(PeriodicMetricReader.create(SdkExporters.metrics(ownMetrics)))
                        .build()) {
            var builder = Gateway.builder().reportMetrics(OpenTelemetryGatewayMetrics.create(meterProvider));
            var in = builder.receiver("in", OtlpReceiver.of(protocol).withAnyPort());
            // Logs have no pipeline, so the gateway refuses them.
            builder.traces().from(in).to("out", toward(protocol, backend.port()));
            try (var gateway = builder.start()) {
                sendThreeSpansAndTwoLogRecords(protocol, gateway.port(in));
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

    private static void sendThreeSpansAndTwoLogRecords(OtlpProtocol protocol, int port) throws InterruptedException {
        try (var sender = toward(protocol, port).withRetry(RetryPolicy.none()).open()) {
            assertThat(sender.export(Fixtures.traceData(
                            Fixtures.span("a", Span.Kind.SERVER),
                            Fixtures.span("b", Span.Kind.SERVER),
                            Fixtures.span("c", Span.Kind.SERVER)))).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(sender.export(Fixtures.logsData(
                            Fixtures.logRecord("one", LogRecord.Severity.INFO),
                            Fixtures.logRecord("two", LogRecord.Severity.INFO)))).isInstanceOf(DeliveryResult.Rejected.class);
        }
    }

    private static OtlpExporter toward(OtlpProtocol protocol, int port) {
        return OtlpExporter.of(protocol).withEndpoint("http://127.0.0.1:" + port);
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
