package dev.nthings.otlp4j.service;

import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import dev.nthings.otlp4j.core.signal.Signal;
import org.junit.jupiter.api.Test;

/// How a builder names components and pipelines, and what it refuses as soon as it is asked.
class GatewayRegistrationTest {

    private final Fakes fakes = new Fakes();
    private final GatewayBuilder builder = Gateway.builder();

    @Test
    void aSecondComponentOfATypeNeedsANameUnlessItIsOfAnotherKind() {
        builder.receiver(fakes.receiver());
        builder.exporter(fakes.exporter("receiver"));
        builder.exporter("archive", fakes.exporter("receiver"));

        assertThatIllegalArgumentException().isThrownBy(() -> builder.exporter(fakes.exporter("receiver")));
    }

    @Test
    void aSecondPipelineOfASignalNeedsAName() {
        builder.traces();
        builder.traces("audit");

        assertThatIllegalArgumentException().isThrownBy(builder::traces);
        assertThatIllegalArgumentException().isThrownBy(() -> builder.traces("audit"));
    }

    @Test
    void aPipelineRefusesAHandleOfAnotherBuilder() {
        var foreign = Gateway.builder().input(Signal.TRACES);

        assertThatIllegalArgumentException().isThrownBy(() -> builder.traces().from(foreign));
    }
}
