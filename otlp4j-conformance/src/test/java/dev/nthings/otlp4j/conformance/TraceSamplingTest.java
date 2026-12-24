package dev.nthings.otlp4j.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import dev.nthings.otlp4j.components.sampling.ProbabilitySampler;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// Samplers in gateways that exchange traces over real connections.
@Timeout(60)
class TraceSamplingTest {

    @DisplayName("a second gateway knows the ratio of the first, and drops only what is above its own")
    @ParameterizedTest(name = "{0}")
    @EnumSource(OtlpProtocol.class)
    void gatewaysInARowKeepTheLowestRatio(OtlpProtocol protocol) throws InterruptedException {
        var stored = new CopyOnWriteArrayList<TracesData>();
        var last = Gateway.builder();
        var fromFirst = last.receiver(OtlpReceiver.of(protocol).withAnyPort());
        last.traces().from(fromFirst).via(ProbabilitySampler.keep(0.1)).to("store", stored::add);

        try (var second = last.start()) {
            var builder = Gateway.builder();
            var fromApplications = builder.receiver(OtlpReceiver.of(protocol).withAnyPort());
            var toSecond = builder.exporter(toward(protocol, second.port(fromFirst)));
            builder.traces().from(fromApplications).via(ProbabilitySampler.keep(0.5)).to(toSecond);

            try (var first = builder.start();
                    var application = toward(protocol, first.port(fromApplications)).open()) {
                assertThat(application.export(tracesOfOneSpan(10_000))).isInstanceOf(DeliveryResult.Accepted.class);
            }
        }

        var spans = stored.stream().flatMap(data -> data.spans().stream()).toList();
        assertThat(spans.size() / 10_000.0).isCloseTo(0.1, within(0.015));
        assertThat(spans).extracting(Span::traceState).containsOnly("ot=th:e666");
    }

    private static OtlpExporter toward(OtlpProtocol protocol, int port) {
        return OtlpExporter.of(protocol).withEndpoint("http://127.0.0.1:" + port);
    }

    private static TracesData tracesOfOneSpan(int count) {
        var random = new Random(42);
        List<Span> spans = IntStream.range(0, count)
                .mapToObj(_ -> Fixtures.span("GET /cart", Span.Kind.SERVER).toBuilder()
                        .traceId("%016x%016x".formatted(random.nextLong(), random.nextLong()))
                        .build())
                .toList();
        return TracesData.of(Fixtures.checkoutResource(), Fixtures.testScope(), spans);
    }
}
