package dev.nthings.otlp4j.service;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.LOGS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.CONNECTOR_MULTIPLE_DISTINCT_PAIRS;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.CONNECTOR_PAIR_UNSUPPORTED;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.CONNECTOR_USED_AS_EXPORTER_ONLY;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.CONNECTOR_USED_AS_RECEIVER_ONLY;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.CYCLE_DETECTED;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.DUPLICATE_PROCESSOR_IN_PIPELINE;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.EMPTY_PIPELINE;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.EXPORTER_SIGNAL_UNSUPPORTED;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.ORPHANED_COMPONENT;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.PIPELINE_NO_EXPORTERS;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.PIPELINE_NO_RECEIVERS;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.PROCESSOR_SIGNAL_UNSUPPORTED;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.RECEIVER_SIGNAL_UNSUPPORTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.SignalPair;
import dev.nthings.otlp4j.service.validation.Diagnostic;
import dev.nthings.otlp4j.service.validation.DiagnosticCode;
import dev.nthings.otlp4j.service.validation.GraphValidationException;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/// One test per diagnostic a build can report. A pipeline is wired from typed handles, so a missing or
/// wrong-kind reference cannot be expressed; these cover what the handle types leave to validation.
/// Every case also proves that validation runs before any component is created.
class DiagnosticsTest {

    private static final ComponentId R = ComponentId.parse("otlp");
    private static final ComponentId E = ComponentId.parse("otlpexp");
    private static final ComponentId P = ComponentId.parse("batch");
    private static final ComponentId C = ComponentId.parse("spanmetrics");
    private static final ComponentId C2 = ComponentId.parse("metricstraces");
    private static final PipelineId TRACES_PIPE = PipelineId.of(TRACES);
    private static final PipelineId METRICS_PIPE = PipelineId.of(METRICS);
    private static final PipelineId LOGS_PIPE = PipelineId.of(LOGS);

    private final Fakes.Log log = new Fakes.Log();

    private Fakes.ReceiverFactoryImpl receiver(Set<SignalDescriptor<?>> supported) {
        return new Fakes.ReceiverFactoryImpl("otlp", log, supported);
    }

    private Fakes.ExporterFactoryImpl exporter(Set<SignalDescriptor<?>> supported) {
        return new Fakes.ExporterFactoryImpl("otlpexp", log, supported, null);
    }

    private Fakes.ProcessorFactoryImpl processor(Set<SignalDescriptor<?>> supported) {
        return new Fakes.ProcessorFactoryImpl("batch", log, supported);
    }

    private Fakes.ConnectorFactoryImpl connector(String type, SignalPair<?, ?>... pairs) {
        return new Fakes.ConnectorFactoryImpl(type, log, Fakes.pairs(pairs));
    }

    private Set<DiagnosticCode> codesOf(Consumer<GatewayBuilder> setup) {
        var gw = Gateway.builder();
        setup.accept(gw);
        var rejected = catchThrowableOfType(GraphValidationException.class, gw::build);
        assertThat(rejected).as("the build must be rejected").isNotNull();
        assertThat(log.events()).as("no component is created for a rejected gateway").isEmpty();
        return rejected.diagnostics().stream().map(Diagnostic::code).collect(Collectors.toSet());
    }

    @Test
    void emptyPipeline() {
        assertThat(codesOf(gw -> gw.pipeline(TRACES_PIPE, p -> {}))).contains(EMPTY_PIPELINE);
    }

    @Test
    void pipelineNoReceivers() {
        assertThat(codesOf(gw -> {
            var batch = gw.processor(P, processor(null), Fakes.Config.ok());
            var out = gw.exporter(E, exporter(null), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.via(batch).to(out));
        })).contains(PIPELINE_NO_RECEIVERS);
    }

    @Test
    void pipelineNoExporters() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var batch = gw.processor(P, processor(null), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).via(batch));
        })).contains(PIPELINE_NO_EXPORTERS);
    }

    @Test
    void receiverSignalUnsupported() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(Fakes.signals(METRICS)), Fakes.Config.ok());
            var out = gw.exporter(E, exporter(null), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).to(out));
        })).contains(RECEIVER_SIGNAL_UNSUPPORTED);
    }

    @Test
    void processorSignalUnsupported() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var batch = gw.processor(P, processor(Fakes.signals(METRICS)), Fakes.Config.ok());
            var out = gw.exporter(E, exporter(null), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).via(batch).to(out));
        })).contains(PROCESSOR_SIGNAL_UNSUPPORTED);
    }

    @Test
    void exporterSignalUnsupported() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var out = gw.exporter(E, exporter(Fakes.signals(METRICS)), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).to(out));
        })).contains(EXPORTER_SIGNAL_UNSUPPORTED);
    }

    @Test
    void connectorPairUnsupported() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var logsOut = gw.exporter(ComponentId.parse("logsexp"), exporter(null), Fakes.Config.ok());
            var bridge = gw.connector(
                    C, connector("spanmetrics", new SignalPair<>(TRACES, METRICS)), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).to(bridge));
            gw.pipeline(LOGS_PIPE, p -> p.from(bridge).to(logsOut));
        })).contains(CONNECTOR_PAIR_UNSUPPORTED);
    }

    @Test
    void connectorBridgingTwoPairsIsRejectedEvenWhenItSupportsBoth() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var out = gw.exporter(E, exporter(null), Fakes.Config.ok());
            var bridge = gw.connector(C, connector("spanmetrics",
                    new SignalPair<>(TRACES, METRICS), new SignalPair<>(TRACES, LOGS)), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).to(bridge));
            gw.pipeline(METRICS_PIPE, p -> p.from(bridge).to(out));
            gw.pipeline(LOGS_PIPE, p -> p.from(bridge).to(out));
        })).containsExactly(CONNECTOR_MULTIPLE_DISTINCT_PAIRS);
    }

    @Test
    void connectorUsedAsExporterOnly() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var bridge = gw.connector(
                    C, connector("spanmetrics", new SignalPair<>(TRACES, METRICS)), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).to(bridge));
        })).containsExactly(CONNECTOR_USED_AS_EXPORTER_ONLY);
    }

    @Test
    void connectorUsedAsReceiverOnly() {
        assertThat(codesOf(gw -> {
            var out = gw.exporter(E, exporter(null), Fakes.Config.ok());
            var bridge = gw.connector(
                    C, connector("spanmetrics", new SignalPair<>(TRACES, METRICS)), Fakes.Config.ok());
            gw.pipeline(METRICS_PIPE, p -> p.from(bridge).to(out));
        })).containsExactly(CONNECTOR_USED_AS_RECEIVER_ONLY);
    }

    @Test
    void duplicateProcessorInPipeline() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var batch = gw.processor(P, processor(null), Fakes.Config.ok());
            var out = gw.exporter(E, exporter(null), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).via(batch, batch).to(out));
        })).containsExactly(DUPLICATE_PROCESSOR_IN_PIPELINE);
    }

    @Test
    void cycleDetected() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var toMetrics = gw.connector(
                    C, connector("spanmetrics", new SignalPair<>(TRACES, METRICS)), Fakes.Config.ok());
            var toTraces = gw.connector(
                    C2, connector("metricstraces", new SignalPair<>(METRICS, TRACES)), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in, toTraces).to(toMetrics));
            gw.pipeline(METRICS_PIPE, p -> p.from(toMetrics).to(toTraces));
        })).containsExactly(CYCLE_DETECTED);
    }

    @Test
    void connectorFeedingItsOwnPipelineIsACycle() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var loop = gw.connector(
                    C, connector("spanmetrics", new SignalPair<>(TRACES, TRACES)), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in, loop).to(loop));
        })).containsExactly(CYCLE_DETECTED);
    }

    @Test
    void orphanedComponent() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
            var out = gw.exporter(E, exporter(null), Fakes.Config.ok());
            gw.exporter(ComponentId.parse("otlpexp2"), exporter(null), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).to(out));
        })).containsExactly(ORPHANED_COMPONENT);
    }

    @Test
    void reportsEveryProblemOfOneGatewayTogether() {
        assertThat(codesOf(gw -> {
            var in = gw.receiver(R, receiver(Fakes.signals(METRICS)), Fakes.Config.ok());
            var out = gw.exporter(E, exporter(null), Fakes.Config.ok());
            gw.processor(P, processor(null), Fakes.Config.ok());
            gw.pipeline(TRACES_PIPE, p -> p.from(in).to(out));
            gw.pipeline(LOGS_PIPE, p -> p.from(in));
        })).containsExactlyInAnyOrder(
                RECEIVER_SIGNAL_UNSUPPORTED, PIPELINE_NO_EXPORTERS, ORPHANED_COMPONENT);
    }

    @Test
    void validConfigDoesNotThrow() {
        var gw = Gateway.builder();
        var in = gw.receiver(R, receiver(null), Fakes.Config.ok());
        var out = gw.exporter(E, exporter(null), Fakes.Config.ok());
        gw.pipeline(TRACES_PIPE, p -> p.from(in).to(out));
        var runtime = gw.build();
        assertThat(runtime).isNotNull();
        runtime.close();
    }
}
