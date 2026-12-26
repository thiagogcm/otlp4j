package dev.nthings.otlp4j.components.sampling;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TraceId;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class ProbabilitySamplerTest {

    private static final int TRACES_SENT = 20_000;

    @Test
    void keepsItsShareOfTheTracesAndEveryoneOfThemWhole() throws InterruptedException {
        var tenth = new CopyOnWriteArrayList<TracesData>();
        var half = new CopyOnWriteArrayList<TracesData>();
        var metrics = new RecordingGatewayMetrics();
        var builder = Gateway.builder().reportMetrics(metrics);
        var app = builder.input(TRACES);
        builder.traces("tenth").from(app).via(ProbabilitySampler.keep(0.1)).to("tenth", tenth::add);
        builder.traces("half").from(app).via(ProbabilitySampler.keep(0.5)).to("half", half::add);

        var ids = traceIds();
        try (var gateway = builder.start()) {
            // The spans of a trace arrive in two requests.
            assertThat(gateway.input(app).submit(oneSpanOfEach(ids))).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(gateway.input(app).submit(oneSpanOfEach(ids))).isInstanceOf(DeliveryResult.Accepted.class);
        }

        assertThat(tenth).hasSize(2);
        assertThat(traceIds(tenth.getFirst())).isEqualTo(traceIds(tenth.getLast()));
        assertThat(traceIds(half.getFirst())).containsAll(traceIds(tenth.getFirst()));
        assertThat((double) tenth.getFirst().spanCount() / TRACES_SENT).isCloseTo(0.1, within(0.01));
        assertThat((double) half.getFirst().spanCount() / TRACES_SENT).isCloseTo(0.5, within(0.02));
        assertThat(tenth.getFirst().spans()).extracting(Span::traceState).containsOnly("ot=th:e666");
        var kept = 2 * (tenth.getFirst().spanCount() + half.getFirst().spanCount());
        assertThat(metrics.counterValue("otlp4j.processor.dropped.items")).isEqualTo(4 * TRACES_SENT - kept);
    }

    @Test
    void aRequestWithNothingToKeepIsAcceptedAndNotForwarded() throws InterruptedException {
        var forwarded = new CopyOnWriteArrayList<TracesData>();
        var builder = Gateway.builder();
        var app = builder.input(TRACES);
        builder.traces().from(app).via(ProbabilitySampler.keep(0.1)).to("capture", forwarded::add);

        try (var gateway = builder.start()) {
            var rejected = oneSpanOfEach(List.of("00000000000000000000000000000001"));
            assertThat(gateway.input(app).submit(rejected)).isInstanceOf(DeliveryResult.Accepted.class);
        }

        assertThat(forwarded).isEmpty();
    }

    private static List<String> traceIds() {
        var random = new Random(42);
        return IntStream.range(0, TRACES_SENT)
                .mapToObj(_ -> "%016x%016x".formatted(random.nextLong(), random.nextLong()))
                .toList();
    }

    private static TracesData oneSpanOfEach(List<String> traceIds) {
        return Fixtures.traceData(traceIds.stream()
                .map(id -> Fixtures.span("span", Span.Kind.SERVER).toBuilder().traceId(id).build())
                .toArray(Span[]::new));
    }

    private static Set<TraceId> traceIds(TracesData data) {
        return data.spans().stream().map(Span::traceId).collect(Collectors.toSet());
    }
}
