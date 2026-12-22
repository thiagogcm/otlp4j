package dev.nthings.otlp4j.service;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import org.junit.jupiter.api.Test;

/// What a gateway builder refuses at registration and wiring time.
class GatewayRegistrationTest {

    private static final ComponentId ID = ComponentId.parse("x");
    private final Fakes.Log log = new Fakes.Log();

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
}
