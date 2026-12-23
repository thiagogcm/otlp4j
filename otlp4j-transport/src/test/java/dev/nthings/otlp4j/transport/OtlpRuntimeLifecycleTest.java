package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CancellationException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
@DisplayName("owned OTLP runtimes")
class OtlpRuntimeLifecycleTest {

    private static final Duration SHORT = Duration.ofSeconds(2);
    private static final ComponentContext COMPONENT_CONTEXT =
            new ComponentContext(GatewayMetrics.noop(), Clock.systemUTC());
    private static final Payload<TracesData> EMPTY_TRACES =
            Payload.of(TRACES, new TracesData(List.of()));

    @Test
    @DisplayName("an exporter is inert until started and rejects work after shutdown")
    void exporterHasExplicitLifecycle() throws Exception {
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .protocol(OtlpProtocol.HTTP_PROTOBUF)
                        .endpoint("127.0.0.1", 1)
                        .build())
                .build();
        assertThat(exporter.isStarted()).isFalse();
        exporter.flush(SHORT);

        exporter.shutdown(SHORT);
        assertThat(exporter.isStarted()).isFalse();
        assertThatThrownBy(exporter::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already stopped");
        exporter.shutdown(SHORT);
        // A stopped exporter reports shutdown as a typed result; only an exporter that was never
        // started is a misuse, which fails the stage.
        assertThat(exporter.export(TRACES, EMPTY_TRACES.data()).toCompletableFuture().join())
                .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                    assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
                    assertThat(rejected.reason()).isEqualTo(DeliveryReason.SHUTDOWN);
                });
        var neverStarted = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .protocol(OtlpProtocol.HTTP_PROTOBUF)
                        .endpoint("127.0.0.1", 1)
                        .build())
                .build();
        assertThatThrownBy(() -> neverStarted.export(TRACES, EMPTY_TRACES.data()).toCompletableFuture().join())
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not been started");
    }

    @Test
    @DisplayName("an exporter starts idempotently, bounds context, flushes, and shuts down")
    void exporterLifecycleAndContext() throws Exception {
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .endpoint("127.0.0.1", 1)
                        .build())
                .build();
        exporter.start();
        exporter.start();
        assertThat(exporter.isStarted()).isTrue();
        exporter.flush(SHORT);

        var expired = ConsumeContext.of(
                ClientMetadata.empty(), new Deadline(Instant.now().minusSeconds(1)));
        assertThatThrownBy(() -> exporter.export(expired, EMPTY_TRACES).toCompletableFuture().join())
                .hasCauseInstanceOf(CancellationException.class);

        exporter.shutdown(SHORT);
        assertThat(exporter.isStarted()).isFalse();
        exporter.shutdown(SHORT);
    }

    @Test
    @DisplayName("shared graph facets retain one exporter until the final shutdown")
    void sharedFacetsUseReferenceCounting() throws Exception {
        var id = ComponentId.parse("otlp/shared");
        var create = new CreateContext(id, COMPONENT_CONTEXT);
        var config = OtlpExporterConfig.defaults()
                .toBuilder()
                .endpoint("127.0.0.1", 1)
                .build();
        var factory = new OtlpExporterFactory();
        Exporter<?> traces = factory.create(create, config, TRACES);
        Exporter<?> metrics = factory.create(create, config, METRICS);
        var owner = create.sharedComponents().computeIfAbsent(id, () -> {
            throw new AssertionError("factory did not register its shared exporter");
        });

        traces.start();
        assertThat(owner).isInstanceOf(OtlpExporter.class);
        var exporter = (OtlpExporter) owner;
        assertThat(exporter.isStarted()).isTrue();
        traces.flush(TimeBudget.of(SHORT));

        traces.shutdown(TimeBudget.of(SHORT));
        assertThat(exporter.isStarted()).isTrue();
        metrics.shutdown(TimeBudget.of(SHORT));
        assertThat(exporter.isStarted()).isFalse();
    }

    @Test
    @DisplayName("a receiver binds one port through its owned lifecycle")
    void receiverLifecycle() throws Exception {
        var receiver = OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder()
                        .protocol(OtlpProtocol.HTTP_PROTOBUF)
                        .ephemeralPort()
                        .build())
                .build();
        assertThat(receiver.isStarted()).isFalse();
        assertThat(receiver.port()).isZero();
        receiver.start();
        receiver.start();
        assertThat(receiver.isStarted()).isTrue();
        assertThat(receiver.port()).isPositive();

        receiver.shutdown(Duration.ofSeconds(5));
        assertThat(receiver.isStarted()).isFalse();
        receiver.shutdown(Duration.ofSeconds(1));
    }
}
