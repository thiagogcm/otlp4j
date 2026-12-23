package dev.nthings.otlp4j.transport.internal.server;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class ExportEndpointTest {

    private static final ComponentId RECEIVER = ComponentId.parse("otlp/in");

    @Test
    void aRequestThatCannotBeDecodedIsCountedAndGivesItsPlaceBack() {
        var metrics = new RecordingGatewayMetrics();
        var admission = new AdmissionControl(OtlpReceiverConfig.defaults(), metrics, RECEIVER);
        var endpoint = new ExportEndpoint<>(TRACES, new SignalSource<>(TRACES, RECEIVER, null, metrics), admission,
                ComponentContext.defaults().withMetrics(metrics));

        var reply = endpoint.serve(Map.of(), new byte[] {1, 2, 3}, WireEncoding.PROTOBUF, Duration.ofSeconds(5),
                new CompletableFuture<>()).toCompletableFuture().join();

        assertThat(reply).isInstanceOf(ExportEndpoint.Reply.Malformed.class);
        assertThat(metrics.counterValue(
                "otlp4j.receiver.request.malformed", GatewayMetrics.attributes(RECEIVER, TRACES))).isEqualTo(1);
        assertThat(admission.inFlightRequests()).isZero();
    }
}
