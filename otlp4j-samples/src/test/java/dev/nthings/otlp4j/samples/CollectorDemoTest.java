package dev.nthings.otlp4j.samples;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpReceiver;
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

    @Test
    @DisplayName("delivers every signal without the probes and the user ids")
    void deliversEverySignal() throws InterruptedException {
        var received = new CopyOnWriteArrayList<SignalData>();
        var traffic = new ShopTraffic(new Random(1));
        var order = traffic.order();

        var backendBuilder = Gateway.builder();
        var backendIn = backendBuilder.receiver(OtlpReceiver.grpc().withAnyPort());
        var capture = backendBuilder.exporter(ExporterFactory.of("capture", received::add));
        for (var signal : Signal.values()) {
            backendBuilder.pipeline(signal).from(backendIn).to(capture);
        }
        try (var backend = backendBuilder.start()) {
            var gatewayBuilder = Gateway.builder();
            var gatewayIn = gatewayBuilder.receiver(OtlpReceiver.grpc().withAnyPort());
            CollectorDemo.wire(gatewayBuilder, gatewayIn, to(backend.port(backendIn)));
            try (var gateway = gatewayBuilder.start(); var client = to(gateway.port(gatewayIn)).open()) {
                for (var batch : List.of(
                        order.traces(), traffic.probe(), order.logs(), traffic.metrics(), traffic.profile())) {
                    assertThat(client.export(batch)).isInstanceOf(DeliveryResult.Accepted.class);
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

    private static OtlpExporter to(int port) {
        return OtlpExporter.grpc("http://localhost:" + port);
    }

    private static <T extends SignalData> Stream<T> received(List<SignalData> received, Class<T> type) {
        return received.stream().filter(type::isInstance).map(type::cast);
    }

    private static Stream<Resource> resources(SignalData batch) {
        return switch (batch) {
            case TracesData traces -> traces.resourceSpans().stream().map(TracesData.ResourceSpans::resource);
            case MetricsData metrics -> metrics.resourceMetrics().stream().map(MetricsData.ResourceMetrics::resource);
            case LogsData logs -> logs.resourceLogs().stream().map(LogsData.ResourceLogs::resource);
            case ProfilesData profiles -> profiles.resourceProfiles().stream().map(ProfilesData.ResourceProfiles::resource);
        };
    }
}
