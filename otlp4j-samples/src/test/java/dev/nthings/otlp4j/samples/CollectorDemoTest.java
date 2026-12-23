package dev.nthings.otlp4j.samples;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.LOGS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.PROFILES;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpReceiverFactory;
import java.time.Clock;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
@DisplayName("Collector demo")
class CollectorDemoTest {

    private static final ComponentId IN = ComponentId.parse("otlp/in");

    @Test
    @DisplayName("delivers every signal without the probes and the user ids")
    void deliversEverySignal() {
        var received = new CopyOnWriteArrayList<>();
        var graph = Gateway.builder();
        var in = graph.receiver(IN, new OtlpReceiverFactory(), OtlpReceiverConfig.defaults().withEphemeralPort());
        var capture = graph.exporter(ComponentId.parse("capture"),
                ExporterFactory.of("capture", (context, payload, provenance) -> {
                    received.add(payload.data());
                    return DeliveryResult.acceptedStage(provenance);
                }));
        for (var signal : List.of(TRACES, METRICS, LOGS, PROFILES)) {
            graph.pipeline(PipelineId.of(signal), path -> path.from(in).to(capture));
        }

        var traffic = new ShopTraffic(new Random(1));
        var order = traffic.order();
        try (var backend = graph.build()) {
            backend.start();
            try (var gateway = CollectorDemo.gateway(OtlpReceiverConfig.defaults().withEphemeralPort(),
                    to(backend.boundPort(IN).orElseThrow()),
                    new ComponentContext(GatewayMetrics.noop(), Clock.systemUTC()))) {
                gateway.start();
                try (var client = OtlpExporter.builder().config(to(gateway.boundPort(IN).orElseThrow())).build()) {
                    client.start();
                    send(client, TRACES, order.traces());
                    send(client, TRACES, traffic.probe());
                    send(client, LOGS, order.logs());
                    send(client, METRICS, traffic.metrics());
                    send(client, PROFILES, traffic.profile());
                }
            }
        }

        var spans = received(received, TracesData.class).flatMap(traces -> traces.spans().stream()).toList();
        assertThat(spans).extracting(span -> span.name())
                .containsExactlyInAnyOrder("POST /checkout", "POST /charge", "POST /charge", "INSERT payments");
        assertThat(spans).extracting(span -> span.attributes().getString(ShopTraffic.ENDUSER_ID))
                .containsOnly("***", null);
        assertThat(received(received, LogsData.class).flatMap(logs -> logs.logRecords().stream()))
                .containsExactlyElementsOf(order.logs().logRecords());
        assertThat(received(received, MetricsData.class).flatMap(metrics -> metrics.metrics().stream()))
                .extracting(metric -> metric.name())
                .containsOnlyOnce(ShopTraffic.ORDERS_METRIC, "shop.carts.open")
                .contains("traces.span.metrics.calls", "traces.span.metrics.duration");
        assertThat(received(received, ProfilesData.class).mapToInt(ProfilesData::profileCount).sum()).isEqualTo(1);
        assertThat(received.stream().flatMap(CollectorDemoTest::resources))
                .extracting(resource -> resource.attributes().getString("deployment.environment.name"))
                .containsOnly("demo");
    }

    private static <T> void send(OtlpExporter client, SignalDescriptor<T> signal, T batch) {
        assertThat(client.export(signal, batch).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
    }

    private static OtlpExporterConfig to(int port) {
        return OtlpExporterConfig.builder().endpoint("localhost", port).build();
    }

    private static <T> Stream<T> received(List<Object> received, Class<T> type) {
        return received.stream().filter(type::isInstance).map(type::cast);
    }

    private static Stream<Resource> resources(Object batch) {
        return switch (batch) {
            case TracesData traces -> traces.resourceSpans().stream().map(TracesData.ResourceSpans::resource);
            case MetricsData metrics -> metrics.resourceMetrics().stream().map(MetricsData.ResourceMetrics::resource);
            case LogsData logs -> logs.resourceLogs().stream().map(LogsData.ResourceLogs::resource);
            case ProfilesData profiles -> profiles.resourceProfiles().stream().map(ProfilesData.ResourceProfiles::resource);
            default -> throw new IllegalArgumentException(batch.getClass().getName());
        };
    }
}
