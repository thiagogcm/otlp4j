package dev.nthings.otlp4j.service;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.signal.SignalPair;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/// Proves the lifecycle order: downstream-first instantiation and start, upstream-first shutdown, and
/// rollback of every created component when a start fails. The topology is the linear chain
/// `otlp -> batch/1 -> batch/2 -> otlpexp`, so every order is unique.
class LifecycleOrderTest {

    private static final ComponentId R = ComponentId.parse("otlp");
    private static final ComponentId P1 = ComponentId.parse("batch/1");
    private static final ComponentId P2 = ComponentId.parse("batch/2");
    private static final ComponentId E = ComponentId.parse("otlpexp");
    private static final PipelineId TRACES_PIPE = PipelineId.of(TRACES);

    private final Fakes.Log log = new Fakes.Log();

    private GatewayBuilder chain(boolean failMiddleProcessor) {
        var recv = new Fakes.ReceiverFactoryImpl("otlp", log, null);
        var proc = new Fakes.ProcessorFactoryImpl("batch", log, null);
        var exp = new Fakes.ExporterFactoryImpl("otlpexp", log, null, null);
        var gw = Gateway.builder();
        var in = gw.receiver(R, recv, Fakes.Config.ok());
        var first = gw.processor(P1, proc, failMiddleProcessor ? Fakes.Config.failingStart() : Fakes.Config.ok());
        var second = gw.processor(P2, proc, Fakes.Config.ok());
        var out = gw.exporter(E, exp, Fakes.Config.ok());
        gw.service(new ServiceOptions(Duration.ofSeconds(5), Duration.ofSeconds(5)));
        gw.pipeline(TRACES_PIPE, p -> p.from(in).via(first, second).to(out));
        return gw;
    }

    private List<String> filtered(String prefix) {
        return log.events().stream()
                .filter(e -> e.startsWith(prefix))
                .map(e -> e.substring(prefix.length()))
                .toList();
    }

    @Test
    void createsAndStartsDownstreamFirst() {
        var runtime = chain(false).build();
        runtime.start();
        assertThat(filtered("create:")).containsExactly("otlpexp", "batch/2", "batch/1", "otlp");
        assertThat(filtered("start:")).containsExactly("otlpexp", "batch/2", "batch/1", "otlp");
        runtime.shutdown(Duration.ofSeconds(5)).toCompletableFuture().join();
    }

    @Test
    void shutsDownUpstreamFirst() {
        var runtime = chain(false).build();
        runtime.start();
        runtime.shutdown(Duration.ofSeconds(5)).toCompletableFuture().join();
        assertThat(filtered("shutdown:")).containsExactly("otlp", "batch/1", "batch/2", "otlpexp");
    }

    @Test
    void rollsBackAllCreatedComponentsOnStartFailure() {
        var runtime = chain(true).build();

        var failure = catchThrowableOfType(GatewayLifecycleException.class, runtime::start);

        assertThat(failure).isNotNull();
        assertThat(failure.component()).isEqualTo(P1);
        // otlpexp, batch/2 started; batch/1 failed; otlp never started.
        assertThat(filtered("start:")).containsExactly("otlpexp", "batch/2", "batch/1");
        // All created components own resources, including failed and unstarted components.
        assertThat(filtered("shutdown:")).containsExactly("otlp", "batch/1", "batch/2", "otlpexp");
    }

    @Test
    void startsAConnectorAfterThePipelineItFeedsAndBeforeTheOneFeedingIt() {
        var metricsOut = ComponentId.parse("metricsexp");
        var bridge = ComponentId.parse("spanmetrics");
        var gw = Gateway.builder();
        var in = gw.receiver(R, new Fakes.ReceiverFactoryImpl("otlp", log, null), Fakes.Config.ok());
        var first = gw.processor(P1, new Fakes.ProcessorFactoryImpl("batch", log, null), Fakes.Config.ok());
        var second = gw.processor(P2, new Fakes.ProcessorFactoryImpl("batch", log, null), Fakes.Config.ok());
        var out = gw.exporter(
                metricsOut, new Fakes.ExporterFactoryImpl("metricsexp", log, null, null), Fakes.Config.ok());
        var count = gw.connector(bridge, new Fakes.ConnectorFactoryImpl(
                "spanmetrics", log, Fakes.pairs(new SignalPair<>(TRACES, METRICS))), Fakes.Config.ok());
        // The traces pipeline is declared first but depends on the metrics pipeline through the connector.
        gw.pipeline(TRACES_PIPE, p -> p.from(in).via(first).to(count));
        gw.pipeline(PipelineId.of(METRICS), p -> p.from(count).via(second).to(out));

        var runtime = gw.build();
        runtime.start();
        runtime.close();

        assertThat(filtered("start:")).containsExactly("metricsexp", "batch/2", "spanmetrics", "batch/1", "otlp");
        assertThat(filtered("shutdown:")).containsExactly("otlp", "batch/1", "spanmetrics", "batch/2", "metricsexp");
    }
}
