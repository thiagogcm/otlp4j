package dev.nthings.otlp4j.service;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.service.validation.Diagnostic;
import dev.nthings.otlp4j.service.validation.DiagnosticCode;
import dev.nthings.otlp4j.service.validation.GraphValidationException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/// Registration and value-type invariants: what a builder refuses at registration and wiring time,
/// the service options' deadlines, and the diagnostic types.
class ValueTypesTest {

    private static final ComponentId ID = ComponentId.parse("x");
    private final Fakes.Log log = new Fakes.Log();

    @Test
    void registrationsRejectAMissingFactoryOrConfig() {
        var gw = Gateway.builder();
        var rf = new Fakes.ReceiverFactoryImpl("otlp", log, null);
        assertThatThrownBy(() -> gw.receiver(ID, null, Fakes.Config.ok())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> gw.receiver(ID, rf, null)).isInstanceOf(IllegalArgumentException.class);
        var pf = new Fakes.ProcessorFactoryImpl("batch", log, null);
        assertThatThrownBy(() -> gw.processor(ID, null, Fakes.Config.ok())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> gw.processor(ID, pf, null)).isInstanceOf(IllegalArgumentException.class);
        var ef = new Fakes.ExporterFactoryImpl("e", log, null, null);
        assertThatThrownBy(() -> gw.exporter(ID, null, Fakes.Config.ok())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> gw.exporter(ID, ef, null)).isInstanceOf(IllegalArgumentException.class);
        var cf = new Fakes.ConnectorFactoryImpl("c", log, Fakes.pairs());
        assertThatThrownBy(() -> gw.connector(ID, null, Fakes.Config.ok())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> gw.connector(ID, cf, null)).isInstanceOf(IllegalArgumentException.class);
        // A rejected registration leaves the id free.
        assertThat(gw.receiver(ID, rf, Fakes.Config.ok()).id()).isEqualTo(ID);
    }

    @Test
    void anIdIsUniqueWithinItsKindOnly() {
        var gw = Gateway.builder();
        gw.receiver(ID, new Fakes.ReceiverFactoryImpl("otlp", log, null), Fakes.Config.ok());
        gw.exporter(ID, new Fakes.ExporterFactoryImpl("e", log, null, null), Fakes.Config.ok());

        assertThatThrownBy(() -> gw.input(ID, TRACES))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate registration: x");
        assertThatThrownBy(() -> gw.exporter(ID, new Fakes.ExporterFactoryImpl("e", log, null, null)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aPipelineRejectsAHandleFromAnotherBuilderAndARepeatedId() {
        var gw = Gateway.builder();
        var in = gw.receiver(ID, new Fakes.ReceiverFactoryImpl("otlp", log, null), Fakes.Config.ok());
        var out = gw.exporter(ID, new Fakes.ExporterFactoryImpl("e", log, null, null), Fakes.Config.ok());
        var foreign = Gateway.builder()
                .exporter(ID, new Fakes.ExporterFactoryImpl("e", log, null, null), Fakes.Config.ok());

        assertThatThrownBy(() -> gw.pipeline(PipelineId.of(TRACES), p -> p.from(in).to(foreign)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("another builder");
        gw.pipeline(PipelineId.of(TRACES), p -> p.from(in).to(out));
        assertThatThrownBy(() -> gw.pipeline(PipelineId.of(TRACES), p -> p.from(in).to(out)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate registration: traces");
    }

    @Test
    void serviceOptionsValidateDeadlines() {
        assertThatThrownBy(() -> new ServiceOptions(Duration.ZERO, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ServiceOptions(Duration.ofSeconds(1), Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void diagnosticTypesRenderAndValidate() {
        var pid = PipelineId.of(TRACES);
        var d = Diagnostic.of(DiagnosticCode.CYCLE_DETECTED, "loop", ID, pid);
        assertThatThrownBy(() -> new Diagnostic(null, "m", Optional.empty(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Diagnostic(DiagnosticCode.EMPTY_PIPELINE, null, Optional.empty(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
        var ex = new GraphValidationException(List.of(d));
        assertThat(ex.diagnostics()).containsExactly(d);
        assertThat(ex.getMessage()).contains("CYCLE_DETECTED");
        assertThatThrownBy(() -> new GraphValidationException(List.of())).isInstanceOf(IllegalArgumentException.class);
    }
}
