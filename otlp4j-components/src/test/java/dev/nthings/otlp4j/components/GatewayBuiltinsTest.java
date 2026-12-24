package dev.nthings.otlp4j.components;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.components.memory.MemoryLimiter;
import dev.nthings.otlp4j.components.routing.Match;
import dev.nthings.otlp4j.components.routing.ResourceFilter;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class GatewayBuiltinsTest {

    @Test
    void filteredPipelinesSplitAPayloadBehindTheMemoryLimiter() throws InterruptedException {
        var checkout = new CopyOnWriteArrayList<TracesData>();
        var billing = new CopyOnWriteArrayList<TracesData>();
        var builder = Gateway.builder();
        var app = builder.input(TRACES);
        builder.traces("checkout").from(app)
                .via(MemoryLimiter.defaults().withLimitBytes(Long.MAX_VALUE))
                .via(ResourceFilter.keep(Match.resourceAttribute("service.name", "checkout")))
                .to("capture", checkout::add);
        builder.traces("billing").from(app)
                .via(ResourceFilter.keep(Match.resourceAttribute("service.name", "billing")))
                .to("capture", billing::add);

        try (var gateway = builder.start()) {
            var mixed = new TracesData(List.of(spansOf("billing", 2), spansOf("checkout", 3)));
            assertThat(gateway.input(app).submit(mixed)).isInstanceOf(DeliveryResult.Accepted.class);
        }

        assertThat(checkout).containsExactly(new TracesData(List.of(spansOf("checkout", 3))));
        assertThat(billing).containsExactly(new TracesData(List.of(spansOf("billing", 2))));
    }

    private static TracesData.ResourceSpans spansOf(String service, int count) {
        var spans = IntStream.range(0, count).mapToObj(i -> Fixtures.span("span-" + i, Span.Kind.SERVER)).toList();
        return new TracesData.ResourceSpans(Resource.ofService(service), "",
                List.of(new TracesData.ScopeSpans(InstrumentationScope.EMPTY, "", spans)));
    }
}
