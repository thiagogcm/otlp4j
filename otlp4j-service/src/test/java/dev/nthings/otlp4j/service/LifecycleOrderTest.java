package dev.nthings.otlp4j.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.service.Fakes.Fault;
import org.junit.jupiter.api.Test;

class LifecycleOrderTest {

    private final Fakes fakes = new Fakes();

    private GatewayBuilder chain(Fault ofFirstProcessor) {
        var builder = Gateway.builder();
        builder.traces()
                .from(builder.receiver(fakes.receiver()))
                .via(fakes.processor("first", ofFirstProcessor))
                .via(fakes.processor("second"))
                .to(fakes.exporter("sink"));
        return builder;
    }

    @Test
    void createsAndStartsDownstreamFirstAndStopsUpstreamFirst() {
        chain(Fault.NONE).start().close();

        assertThat(fakes.events("create"))
                .containsExactly("sink/traces", "second/traces", "first/traces", "receiver");
        assertThat(fakes.events("start"))
                .containsExactly("sink/traces", "second/traces", "first/traces", "receiver");
        assertThat(fakes.events("shutdown"))
                .containsExactly("receiver", "first/traces", "second/traces", "sink/traces");
    }

    @Test
    void aFailedStartStopsEveryComponentThatWasCreated() {
        var failure = catchThrowableOfType(GatewayLifecycleException.class, chain(Fault.START)::start);

        assertThat(failure.component()).hasToString("first/traces");
        assertThat(fakes.events("start")).containsExactly("sink/traces", "second/traces", "first/traces");
        assertThat(fakes.events("shutdown"))
                .containsExactly("receiver", "first/traces", "second/traces", "sink/traces");
    }

    @Test
    void startsAConnectorAfterThePipelineItFeedsAndBeforeTheOneFeedingIt() {
        var builder = Gateway.builder();
        var bridge = builder.connector(fakes.connector("bridge", Signal.TRACES, Signal.METRICS));
        // The traces pipeline is declared first but depends on the metrics pipeline through the connector.
        builder.traces()
                .from(builder.receiver(fakes.receiver())).via(fakes.processor("first")).to(bridge);
        builder.metrics().from(bridge).via(fakes.processor("second")).to(fakes.exporter("sink"));

        builder.start().close();

        assertThat(fakes.events("start"))
                .containsExactly("sink/metrics", "second/metrics", "bridge", "first/traces", "receiver");
        assertThat(fakes.events("shutdown"))
                .containsExactly("receiver", "first/traces", "bridge", "second/metrics", "sink/metrics");
    }
}
