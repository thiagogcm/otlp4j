package dev.nthings.otlp4j.conformance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.components.sampling.ProbabilitySampler;
import dev.nthings.otlp4j.components.sampling.TailSampler;
import dev.nthings.otlp4j.components.sampling.TraceMatch;
import dev.nthings.otlp4j.components.sampling.TraceRule;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TraceId;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// Samplers in gateways that exchange traces over real connections.
@Timeout(60)
class TraceSamplingTest {

    /// The parent of a root span.
    private static final String ROOT = "";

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
                assertAccepted(application.export(tracesOfOneSpan(10_000)));
            }
        }

        var spans = stored.stream().flatMap(data -> data.spans().stream()).toList();
        assertThat(spans.size() / 10_000.0).isCloseTo(0.1, within(0.015));
        assertThat(spans).extracting(Span::traceState).containsOnly("ot=th:e666");
    }

    @DisplayName("a trace whose spans come over both protocols is kept whole when one of them failed")
    @ParameterizedTest(name = "stored over {0}")
    @EnumSource(OtlpProtocol.class)
    void aTraceFromSeveralServicesIsDecidedAsOne(OtlpProtocol protocol) throws InterruptedException {
        var stored = new CopyOnWriteArrayList<TracesData>();
        var backend = Gateway.builder();
        var fromSampler = backend.receiver(OtlpReceiver.of(protocol).withAnyPort());
        backend.traces().from(fromSampler).to("store", stored::add);

        try (var store = backend.start()) {
            var builder = Gateway.builder();
            var grpc = builder.receiver("grpc", OtlpReceiver.grpc().withAnyPort());
            var http = builder.receiver("http", OtlpReceiver.http().withAnyPort());
            var toStore = builder.exporter(toward(protocol, store.port(fromSampler)));
            builder.traces().from(grpc, http)
                    .via(TailSampler.of(TraceRule.keep("errors", TraceMatch.hasError()))
                            .withRootWait(Duration.ofMillis(500)))
                    .to(toStore);

            try (var sampler = builder.start();
                    var cart = toward(OtlpProtocol.GRPC, sampler.port(grpc)).open();
                    var payment = toward(OtlpProtocol.HTTP, sampler.port(http)).open()) {
                var failed = Span.Status.error("card declined");
                assertAccepted(cart.export(service("cart", span(1, ROOT, "POST /cart"), span(2, ROOT, "GET /cart"))));
                assertAccepted(payment.export(service("payment",
                        span(1, "charge card").toBuilder().status(failed).build(), span(2, "list cards"))));

                await().until(() -> !stored.isEmpty());
                // The decision holds for a span that comes after it.
                assertAccepted(cart.export(service("cart", span(1, "write audit log"), span(2, "write audit log"))));
            }
        }

        var spans = stored.stream().flatMap(data -> data.spans().stream()).toList();
        assertThat(spans).extracting(Span::name)
                .containsExactlyInAnyOrder("POST /cart", "charge card", "write audit log");
        assertThat(spans).extracting(Span::traceId).containsOnly(traceId(1));
        assertThat(spans).extracting(Span::status).contains(Span.Status.error("card declined"));
    }

    @DisplayName("kept traces that together exceed the queue of the exporter all arrive")
    @Test
    void keptTracesPassAQueueThatIsSmallerThanAllOfThem() throws InterruptedException {
        var stored = new CopyOnWriteArrayList<TracesData>();
        var backend = Gateway.builder();
        var fromSampler = backend.receiver(OtlpReceiver.grpc().withAnyPort());
        backend.traces().from(fromSampler).to("store", stored::add);

        try (var store = backend.start()) {
            var queue = QueuePolicy.defaults()
                    .withBatch(BatchPolicy.defaults().withBytes(16 * 1024, 32 * 1024))
                    .withCapacityBytes(64 * 1024);
            var builder = Gateway.builder();
            var fromApplications = builder.receiver(OtlpReceiver.grpc().withAnyPort());
            var toStore = builder.exporter(toward(OtlpProtocol.GRPC, store.port(fromSampler)).withQueue(queue));
            builder.traces().from(fromApplications)
                    .via(TailSampler.of(TraceRule.keep("all", _ -> true)))
                    .to(toStore);

            try (var sampler = builder.start();
                    var application = toward(OtlpProtocol.GRPC, sampler.port(fromApplications)).open()) {
                assertAccepted(application.export(tracesOfOneSpan(2_000)));
                assertThat(sampler.flush(Duration.ofSeconds(30)).isSuccess()).isTrue();
            }
        }

        assertThat(stored.stream().flatMap(data -> data.spans().stream()).map(Span::traceId))
                .hasSize(2_000).doesNotHaveDuplicates();
    }

    private static void assertAccepted(DeliveryResult result) {
        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);
    }

    private static TracesData service(String name, Span... spans) {
        return TracesData.of(Resource.ofService(name), Fixtures.testScope(), spans);
    }

    private static Span span(int trace, String name) {
        return span(trace, "0102030405060708", name);
    }

    private static Span span(int trace, String parent, String name) {
        return Fixtures.span(name, Span.Kind.SERVER).toBuilder().traceId(traceId(trace)).parentSpanId(parent).build();
    }

    private static TraceId traceId(int trace) {
        return new TraceId(0, trace);
    }

    private static OtlpExporter toward(OtlpProtocol protocol, int port) {
        return OtlpExporter.of(protocol).withEndpoint("http://127.0.0.1:" + port);
    }

    private static TracesData tracesOfOneSpan(int count) {
        var random = new Random(42);
        List<Span> spans = IntStream.range(0, count)
                .mapToObj(_ -> Fixtures.span("GET /cart", Span.Kind.SERVER).toBuilder()
                        .traceId(new TraceId(random.nextLong(), random.nextLong()))
                        .build())
                .toList();
        return TracesData.of(Fixtures.checkoutResource(), Fixtures.testScope(), spans);
    }
}
