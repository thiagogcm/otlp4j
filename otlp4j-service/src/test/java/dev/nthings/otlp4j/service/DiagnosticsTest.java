package dev.nthings.otlp4j.service;

import static dev.nthings.otlp4j.core.signal.Signal.LOGS;
import static dev.nthings.otlp4j.core.signal.Signal.METRICS;
import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.CONNECTOR_USED_AS_EXPORTER_ONLY;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.CONNECTOR_USED_AS_RECEIVER_ONLY;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.CYCLE_DETECTED;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.EMPTY_PIPELINE;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.EXPORTER_SIGNAL_UNSUPPORTED;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.ORPHANED_COMPONENT;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.PIPELINE_NO_EXPORTERS;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.PIPELINE_NO_RECEIVERS;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.PROCESSOR_SIGNAL_UNSUPPORTED;
import static dev.nthings.otlp4j.service.validation.DiagnosticCode.RECEIVER_SIGNAL_UNSUPPORTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import dev.nthings.otlp4j.service.validation.Diagnostic;
import dev.nthings.otlp4j.service.validation.DiagnosticCode;
import dev.nthings.otlp4j.service.validation.GraphValidationException;
import java.util.List;
import org.junit.jupiter.api.Test;

/// What a build refuses, before it creates any component.
class DiagnosticsTest {

    private final Fakes fakes = new Fakes();
    private final GatewayBuilder builder = Gateway.builder();

    private List<DiagnosticCode> problems() {
        var refusal = catchThrowableOfType(GraphValidationException.class, builder::build);
        assertThat(refusal).as("the build must be refused").isNotNull();
        assertThat(fakes.events()).as("no component is created for a refused gateway").isEmpty();
        return refusal.diagnostics().stream().map(Diagnostic::code).toList();
    }

    @Test
    void anEmptyPipeline() {
        builder.traces();

        assertThat(problems()).containsExactly(EMPTY_PIPELINE);
    }

    @Test
    void aPipelineThatNothingFeeds() {
        builder.traces().to(fakes.exporter("sink"));

        assertThat(problems()).containsExactly(PIPELINE_NO_RECEIVERS);
    }

    @Test
    void aPipelineThatEndsNowhere() {
        builder.traces().from(builder.receiver(fakes.receiver()));

        assertThat(problems()).containsExactly(PIPELINE_NO_EXPORTERS);
    }

    @Test
    void componentsThatDoNotSupportTheSignal() {
        builder.traces()
                .from(builder.receiver(fakes.receiver(METRICS)))
                .via(fakes.processor("redact", METRICS))
                .to(fakes.exporter("sink", METRICS));

        assertThat(problems()).containsExactly(
                RECEIVER_SIGNAL_UNSUPPORTED, PROCESSOR_SIGNAL_UNSUPPORTED, EXPORTER_SIGNAL_UNSUPPORTED);
    }

    @Test
    void aConnectorThatFeedsNoPipeline() {
        var bridge = builder.connector(fakes.connector("bridge", TRACES, METRICS));
        builder.traces().from(builder.receiver(fakes.receiver())).to(bridge);

        assertThat(problems()).containsExactly(CONNECTOR_USED_AS_EXPORTER_ONLY);
    }

    @Test
    void aConnectorThatNoPipelineEndsIn() {
        var bridge = builder.connector(fakes.connector("bridge", TRACES, METRICS));
        builder.metrics().from(bridge).to(fakes.exporter("sink"));

        assertThat(problems()).containsExactly(CONNECTOR_USED_AS_RECEIVER_ONLY);
    }

    @Test
    void pipelinesThatFeedEachOther() {
        var toMetrics = builder.connector(fakes.connector("to-metrics", TRACES, METRICS));
        var toTraces = builder.connector(fakes.connector("to-traces", METRICS, TRACES));
        builder.traces().from(builder.receiver(fakes.receiver())).from(toTraces).to(toMetrics);
        builder.metrics().from(toMetrics).to(toTraces);

        assertThat(problems()).containsExactly(CYCLE_DETECTED);
    }

    @Test
    void aConnectorThatFeedsItsOwnPipeline() {
        var loop = builder.connector(fakes.connector("loop", TRACES, TRACES));
        builder.traces().from(builder.receiver(fakes.receiver())).from(loop).to(loop);

        assertThat(problems()).containsExactly(CYCLE_DETECTED);
    }

    @Test
    void everyProblemIsReportedTogether() {
        var in = builder.receiver(fakes.receiver(LOGS));
        builder.exporter(fakes.exporter("unused"));
        builder.traces().from(in).to(fakes.exporter("sink"));
        builder.logs().from(in);

        assertThat(problems()).containsExactlyInAnyOrder(
                RECEIVER_SIGNAL_UNSUPPORTED, PIPELINE_NO_EXPORTERS, ORPHANED_COMPONENT);
    }
}
