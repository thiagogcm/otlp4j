package dev.nthings.otlp4j.service;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalPair;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/// End-to-end behaviour of a built runtime: reading a graph-booted receiver's bound port through the
/// runtime component lookup, the graph dump, a best-effort flush, fan-out delivery with result
/// merging, and a connector pipeline that builds, starts, and stops.
class RuntimeBehaviourTest {

    private static final ComponentId R = ComponentId.parse("otlp");
    private static final ComponentId E1 = ComponentId.parse("otlpexp/a");
    private static final ComponentId E2 = ComponentId.parse("otlpexp/b");
    private static final PipelineId TRACES_PIPE = PipelineId.of(TRACES);

    private final Fakes.Log log = new Fakes.Log();

    private final Payload<TracesData> payload =
            Payload.of(TRACES, new TracesData(List.of()));

    private static SignalConsumer<TracesData> tracesConsumer(SignalConsumers bundle) {
        return bundle.consumer(TRACES);
    }

    private GatewayBuilder fanOutGateway(DeliveryResult secondOutcome) {
        var recv = new Fakes.ReceiverFactoryImpl("otlp", log, null);
        var exp1 = new Fakes.ExporterFactoryImpl("otlpexp", log, null, null);
        var exp2 = new Fakes.ExporterFactoryImpl("otlpexp", log, null, secondOutcome);
        var gw = Gateway.builder();
        var in = gw.receiver(R, recv, Fakes.Config.ok());
        var first = gw.exporter(E1, exp1, Fakes.Config.ok());
        var second = gw.exporter(E2, exp2, Fakes.Config.ok());
        gw.pipeline(TRACES_PIPE, p -> p.from(in).to(first, second));
        return gw;
    }

    @Test
    void describeRendersEveryHopAPayloadCanTake() {
        var runtime = fanOutGateway(null).build();

        assertThat(runtime.describe()).isEqualTo("""
                digraph gateway {
                  "receiver otlp" -> "exporter otlpexp/a (traces)" [signal=traces];
                  "receiver otlp" -> "exporter otlpexp/b (traces)" [signal=traces];
                }""");
        runtime.close();
    }

    @Test
    void fanOutDeliversToAllPeersAndMergesAccepted() {
        var runtime = fanOutGateway(null).build();
        runtime.start();

        var receiver = (Fakes.ReceiverImpl) runtime.component(R).orElseThrow();
        var result = tracesConsumer(receiver.consumers())
                .consume(new TestConsumeContext(), payload)
                .toCompletableFuture()
                .join();

        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);
        // Both exporters were delivered to.
        assertThat(log.events()).contains("consume:otlpexp/a", "consume:otlpexp/b");
        runtime.shutdown(Duration.ofSeconds(5)).toCompletableFuture().join();
    }

    @Test
    void twoPipelinesJoiningTheSameReceiverAndExporterDeliverOnce() {
        var recv = new Fakes.ReceiverFactoryImpl("otlp", log, null);
        var exp = new Fakes.ExporterFactoryImpl("otlpexp", log, null, null);
        var gw = Gateway.builder();
        var in = gw.receiver(R, recv, Fakes.Config.ok());
        var out = gw.exporter(E1, exp, Fakes.Config.ok());
        gw.pipeline(TRACES_PIPE, p -> p.from(in).to(out));
        gw.pipeline(PipelineId.of(TRACES, "second"), p -> p.from(in).to(out));
        var runtime = gw.build();
        runtime.start();

        var receiver = (Fakes.ReceiverImpl) runtime.component(R).orElseThrow();
        var result = tracesConsumer(receiver.consumers())
                .consume(new TestConsumeContext(), payload)
                .toCompletableFuture()
                .join();

        // The second pipeline repeats an edge the graph already holds, so the exporter is fed once.
        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(log.events()).filteredOn("consume:otlpexp/a"::equals).hasSize(1);
        runtime.close();
    }

    @Test
    void anExporterSharedByOverlappingProcessorlessPipelinesReceivesAPayloadOnce() {
        var gw = Gateway.builder();
        var in = gw.receiver(R, new Fakes.ReceiverFactoryImpl("otlp", log, null), Fakes.Config.ok());
        var first = gw.exporter(E1, new Fakes.ExporterFactoryImpl("otlpexp", log, null, null), Fakes.Config.ok());
        var second = gw.exporter(E2, new Fakes.ExporterFactoryImpl("otlpexp", log, null, null), Fakes.Config.ok());
        gw.pipeline(TRACES_PIPE, p -> p.from(in).to(first, second));
        gw.pipeline(PipelineId.of(TRACES, "second"), p -> p.from(in).to(first));
        var runtime = gw.build();
        runtime.start();

        var receiver = (Fakes.ReceiverImpl) runtime.component(R).orElseThrow();
        tracesConsumer(receiver.consumers()).consume(new TestConsumeContext(), payload).toCompletableFuture().join();

        assertThat(log.events()).filteredOn(event -> event.startsWith("consume:"))
                .containsExactlyInAnyOrder("consume:otlpexp/a", "consume:otlpexp/b");
        runtime.close();
    }

    @Test
    void aProcessorHandleUsedByTwoPipelinesGetsOneInstancePerPipeline() {
        var p = ComponentId.parse("redact");
        var gw = Gateway.builder();
        var in = gw.receiver(R, new Fakes.ReceiverFactoryImpl("otlp", log, null), Fakes.Config.ok());
        var redact = gw.processor(p, new Fakes.ProcessorFactoryImpl("redact", log, null), Fakes.Config.ok());
        var first = gw.exporter(E1, new Fakes.ExporterFactoryImpl("otlpexp", log, null, null), Fakes.Config.ok());
        var second = gw.exporter(E2, new Fakes.ExporterFactoryImpl("otlpexp", log, null, null), Fakes.Config.ok());
        gw.pipeline(TRACES_PIPE, path -> path.from(in).via(redact).to(first));
        gw.pipeline(PipelineId.of(TRACES, "second"), path -> path.from(in).via(redact).to(second));
        var runtime = gw.build();
        runtime.start();

        var receiver = (Fakes.ReceiverImpl) runtime.component(R).orElseThrow();
        tracesConsumer(receiver.consumers()).consume(new TestConsumeContext(), payload).toCompletableFuture().join();

        assertThat(log.events()).filteredOn("create:redact"::equals).hasSize(2);
        assertThat(log.events()).filteredOn(event -> event.startsWith("consume:")).containsExactlyInAnyOrder(
                "consume:redact", "consume:redact", "consume:otlpexp/a", "consume:otlpexp/b");
        runtime.close();
    }

    @Test
    void fanOutMergePropagatesAPeerRejection() {
        var rejection = DeliveryResult.permanent(
                "downstream refused", new Provenance(E2, ComponentKind.EXPORTER, TRACES));
        var runtime = fanOutGateway(rejection).build();
        runtime.start();

        var receiver = (Fakes.ReceiverImpl) runtime.component(R).orElseThrow();
        var result = tracesConsumer(receiver.consumers())
                .consume(new TestConsumeContext(), payload)
                .toCompletableFuture()
                .join();

        assertThat(result).isInstanceOf(DeliveryResult.Rejected.class);
        assertThat(((DeliveryResult.Rejected) result).disposition()).isEqualTo(Disposition.PERMANENT);
        runtime.shutdown(Duration.ofSeconds(5)).toCompletableFuture().join();
    }

    @Test
    void fanOutWithProcessorBranchBuildsAndDelivers() {
        var p = ComponentId.parse("redact");
        var eSecond = ComponentId.parse("otlpexp/second");
        var recv = new Fakes.ReceiverFactoryImpl("otlp", log, null);
        var processor = new Fakes.ProcessorFactoryImpl("redact", log, null);
        var exp1 = new Fakes.ExporterFactoryImpl("otlpexp", log, null, null);
        var exp2 = new Fakes.ExporterFactoryImpl("otlpexp", log, null, null);

        // The receiver feeds both a processor branch and a direct exporter branch.
        var gw = Gateway.builder();
        var in = gw.receiver(R, recv, Fakes.Config.ok());
        var redact = gw.processor(p, processor, Fakes.Config.ok());
        var first = gw.exporter(E1, exp1, Fakes.Config.ok());
        var second = gw.exporter(eSecond, exp2, Fakes.Config.ok());
        gw.pipeline(TRACES_PIPE, path -> path.from(in).via(redact).to(first));
        gw.pipeline(PipelineId.of(TRACES, "second"), path -> path.from(in).to(second));
        var runtime = gw.build();
        runtime.start();

        var receiver = (Fakes.ReceiverImpl) runtime.component(R).orElseThrow();
        var result = tracesConsumer(receiver.consumers())
                .consume(new TestConsumeContext(), payload)
                .toCompletableFuture()
                .join();

        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(log.events()).contains("consume:redact", "consume:otlpexp/a", "consume:otlpexp/second");
        runtime.close();
    }

    @Test
    void connectorPipelineBuildsStartsAndStops() {
        var eMetrics = ComponentId.parse("metricsexp");
        var connectorId = ComponentId.parse("spanmetrics");
        var recv = new Fakes.ReceiverFactoryImpl("otlp", log, null);
        var exp = new Fakes.ExporterFactoryImpl("metricsexp", log, null, null);
        var connector = new Fakes.ConnectorFactoryImpl(
                "spanmetrics", log, Fakes.pairs(new SignalPair<>(TRACES, METRICS)));

        var gw = Gateway.builder();
        var in = gw.receiver(R, recv, Fakes.Config.ok());
        var out = gw.exporter(eMetrics, exp, Fakes.Config.ok());
        var bridge = gw.connector(connectorId, connector, Fakes.Config.ok());
        gw.pipeline(TRACES_PIPE, p -> p.from(in).to(bridge));
        gw.pipeline(PipelineId.of(METRICS), p -> p.from(bridge).to(out));
        var runtime = gw.build();
        runtime.start();

        assertThat(runtime.component(connectorId)).isPresent();
        assertThat(log.events()).contains("start:spanmetrics", "start:metricsexp", "start:otlp");

        runtime.shutdown(Duration.ofSeconds(5)).toCompletableFuture().join();
        assertThat(log.events()).contains("shutdown:otlp", "shutdown:spanmetrics", "shutdown:metricsexp");
    }
}
