package dev.nthings.otlp4j.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/// The paths a payload takes through a gateway, and what a running gateway tells about itself.
class GatewayTest {

    private static final TracesData BATCH = TracesData.of(
            Resource.EMPTY, InstrumentationScope.of("test"), Span.builder().name("original").build());

    private final Fakes fakes = new Fakes();
    private final GatewayBuilder builder = Gateway.builder();

    @Test
    void theGraphShowsEveryHopAPayloadCanTake() {
        var in = builder.receiver(fakes.receiver());
        builder.traces().from(in).via(fakes.processor("redact"))
                .to(builder.exporter(fakes.exporter("sink")), builder.exporter("copy", fakes.exporter("sink")));

        try (var gateway = builder.build()) {
            assertThat(gateway.toGraphviz()).isEqualTo("""
                    digraph gateway {
                      "receiver receiver" -> "processor redact/traces" [signal=traces];
                      "processor redact/traces" -> "exporter sink (traces)" [signal=traces];
                      "processor redact/traces" -> "exporter sink/copy (traces)" [signal=traces];
                    }""");
        }
    }

    @Test
    void aPayloadReachesEveryTargetAndItsSenderHearsTheWorstResult() throws InterruptedException {
        var refusal = DeliveryResult.permanent("refused");
        var in = builder.input(Signal.TRACES);
        builder.traces().from(in).to(fakes.exporter("good")).to(fakes.exporter("bad", refusal));

        try (var gateway = builder.start()) {
            assertThat(gateway.input(in).submit(BATCH)).isEqualTo(refusal);
        }

        assertThat(fakes.events("consume")).containsExactlyInAnyOrder("good/traces", "bad/traces");
    }

    @Test
    void anExporterThatTwoPipelinesShareGetsAPayloadThatTakesTheSameHopOnce() throws InterruptedException {
        var in = builder.input(Signal.TRACES);
        var shared = builder.exporter(fakes.exporter("shared"));
        builder.traces().from(in).to(shared).to(fakes.exporter("own"));
        builder.traces("second").from(in).to(shared);

        try (var gateway = builder.start()) {
            gateway.input(in).submit(BATCH);
        }

        assertThat(fakes.events("consume")).containsExactlyInAnyOrder("shared", "own/traces");
    }

    @Test
    void aProcessorFactoryGivesEachPipelineAProcessorOfItsOwn() throws InterruptedException {
        var redact = fakes.processor("redact");
        var in = builder.input(Signal.TRACES);
        builder.traces().from(in).via(redact).via(redact).to(fakes.exporter("sink"));
        builder.traces("second").from(in).via("named", redact).to(fakes.exporter("sink"));

        try (var gateway = builder.start()) {
            gateway.input(in).submit(BATCH);
        }

        assertThat(fakes.events("consume")).containsExactlyInAnyOrder(
                "redact/traces", "redact/traces/2", "sink/traces", "redact/named", "sink/traces/second");
    }

    @Test
    void aStageChangesThePayloadOfItsOwnPipelineOnly() throws InterruptedException {
        var mapped = new ArrayList<TracesData>();
        var original = new ArrayList<TracesData>();
        var in = builder.input(Signal.TRACES);
        builder.traces("mapped").from(in).map(_ -> new TracesData(List.of())).to("mapped", mapped::add);
        builder.traces("original").from(in).to("original", original::add);

        try (var gateway = builder.start()) {
            gateway.input(in).submit(BATCH);
        }

        assertThat(mapped).containsExactly(new TracesData(List.of()));
        assertThat(original).containsExactly(BATCH);
    }

    @Test
    void aPortBelongsToAReceiverOfTheSameGateway() {
        var in = builder.receiver(fakes.receiver());
        builder.traces().from(in).to(fakes.exporter("sink"));
        var foreign = Gateway.builder().receiver(fakes.receiver());

        try (var gateway = builder.start()) {
            assertThat(gateway.port(in)).isEqualTo(Fakes.PORT);
            assertThatThrownBy(() -> gateway.port(foreign))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("another gateway");
        }
    }
}
