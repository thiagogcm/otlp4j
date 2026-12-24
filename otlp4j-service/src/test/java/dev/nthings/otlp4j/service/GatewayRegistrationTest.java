package dev.nthings.otlp4j.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.nthings.otlp4j.core.signal.Signal;
import org.junit.jupiter.api.Test;

/// How a builder names components and pipelines, and what it refuses as soon as it is asked.
class GatewayRegistrationTest {

    private final Fakes fakes = new Fakes();
    private final GatewayBuilder builder = Gateway.builder();

    @Test
    void aSecondComponentOfATypeNeedsANameUnlessItIsOfAnotherKind() {
        assertThat(builder.receiver(fakes.receiver()).id()).hasToString("receiver");
        assertThat(builder.exporter(fakes.exporter("receiver")).id()).hasToString("receiver");
        assertThat(builder.exporter("archive", fakes.exporter("receiver")).id()).hasToString("receiver/archive");

        assertThatIllegalArgumentException()
                .isThrownBy(() -> builder.exporter(fakes.exporter("receiver")))
                .withMessage("another component is registered as exporter receiver; give this one a name of its own");
    }

    @Test
    void aSecondExporterOfATypeInOnePipelineNeedsAName() {
        var pipeline = builder.traces().to(fakes.exporter("sink"));

        assertThatIllegalArgumentException()
                .isThrownBy(() -> pipeline.to(fakes.exporter("sink")))
                .withMessageContaining("exporter sink/traces");
        pipeline.to("copy", fakes.exporter("sink"));
    }

    @Test
    void aSecondPipelineOfASignalNeedsAName() {
        builder.traces();
        builder.traces("audit");

        assertThatIllegalArgumentException().isThrownBy(builder::traces)
                .withMessage("there already is a pipeline traces; give this one another name");
        assertThatIllegalArgumentException().isThrownBy(() -> builder.traces("audit"))
                .withMessageContaining("traces/audit");
    }

    @Test
    void aPipelineRefusesAHandleOfAnotherBuilder() {
        var foreign = Gateway.builder().input(Signal.TRACES);

        assertThatIllegalArgumentException()
                .isThrownBy(() -> builder.traces().from(foreign))
                .withMessageContaining("another builder");
    }
}
