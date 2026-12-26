package dev.nthings.otlp4j.components.sampling;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayLifecycleException;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/// Runs the tail sampler in a gateway, between an application input and a capturing exporter.
@Timeout(30)
class TailSamplerTest {

    private static final TailSampler KEEP_ERRORS = TailSampler.of(TraceRule.keep("errors", TraceMatch.hasError()));
    private static final TailSampler KEEP_ALL = TailSampler.of(TraceRule.keep("all", _ -> true));

    private final SettableClock clock = new SettableClock();
    private final RecordingGatewayMetrics metrics = new RecordingGatewayMetrics();
    private final List<Delivery> delivered = new CopyOnWriteArrayList<>();
    private volatile Callable<DeliveryResult> destination = DeliveryResult::accepted;
    private Gateway gateway;
    private TelemetryInput<TracesData> input;

    private record Delivery(ClientMetadata client, TracesData data) {}

    @AfterEach
    void stop() {
        if (gateway != null) {
            gateway.close();
        }
    }

    @Test
    void aTraceIsKeptOrDroppedWholeAlthoughItsSpansArriveInSeveralRequests() throws InterruptedException {
        start(KEEP_ERRORS);

        submit(service("cart"), child(1, "a"), child(2, "b"));
        submit(service("payment"), failed(child(1, "c")), child(2, "d"));
        submit(service("cart"), root(1, "e"), root(2, "f"));
        clock.advance(Duration.ofSeconds(10));

        await().until(() -> !delivered.isEmpty());
        assertThat(delivered).singleElement().satisfies(delivery -> assertThat(delivery.data().resourceSpans())
                .extracting(group -> group.resource().attributes().getString("service.name"), TailSamplerTest::names)
                .containsExactly(tuple("cart", List.of("a", "e")), tuple("payment", List.of("c"))));
        assertThat(decisions("errors", "kept")).isEqualTo(1);
        assertThat(decisions("remainder", "dropped")).isEqualTo(1);
        assertThat(metrics.counterValue("otlp4j.processor.dropped.items")).isEqualTo(3);
        assertThat(metrics.gaugeValue("otlp4j.sampler.held.bytes")).isZero();
    }

    @Test
    void waitsTenSecondsForMoreSpansAfterTheRootAndThirtyWithoutOne() throws InterruptedException {
        start(KEEP_ALL);

        submit(service("cart"), child(1, "without root"));
        clock.advance(Duration.ofSeconds(5));
        submit(service("cart"), root(2, "with root"));

        clock.advance(Duration.ofSeconds(10));
        await().until(() -> !delivered.isEmpty());
        assertThat(deliveredNames()).containsExactly("with root");

        clock.advance(Duration.ofSeconds(15));
        await().until(() -> delivered.size() == 2);
        assertThat(deliveredNames()).containsExactly("with root", "without root");
    }

    @Test
    void spansThatArriveLateFollowTheDecisionAboutTheirTrace() throws InterruptedException {
        start(KEEP_ERRORS);
        submit(service("cart"), failed(root(1, "kept")), root(2, "dropped"));
        gateway.flush(Duration.ofSeconds(10));

        submit(service("cart"), child(1, "late"), failed(child(2, "late and dropped")));

        await().until(() -> delivered.size() == 2);
        assertThat(deliveredNames()).containsExactly("kept", "late");
        assertThat(metrics.counterValue("otlp4j.sampler.late.items")).isEqualTo(2);
    }

    @Test
    void theFirstRuleThatATraceMeetsDecidesWithItsRatio() throws InterruptedException {
        start(TailSampler.of(
                        TraceRule.keep("broken", _ -> {
                            throw new IllegalStateException("a bug");
                        }),
                        TraceRule.drop("health", TraceMatch.anySpan(span -> span.name().equals("GET /health"))),
                        TraceRule.keep("slow", TraceMatch.lastsAtLeast(Duration.ofSeconds(2))),
                        TraceRule.keep("cart", 0.5, TraceMatch.resourceAttribute("service.name", "cart")))
                .withRemainder(0.25));
        // The last 56 bits of a trace id decide: a ratio of one half keeps those from 8 up, a quarter those from c up.
        var low = "0000000000000000007fffffffffffff";
        var middle = "000000000000000000bfffffffffffff";
        var high = "000000000000000000ffffffffffffff";

        submit(service("cart"),
                span(low, "", "cart low"), span(middle, "", "cart middle"),
                failed(span(high.replaceFirst("0", "1"), "", "GET /health")),
                lasting(Duration.ofMillis(1_500), span(low.replaceFirst("0", "1"), "", "slow start")),
                lasting(Duration.ofSeconds(2), span(low.replaceFirst("0", "1"), "", "slow end")));
        submit(service("payment"),
                span(middle.replaceFirst("0", "2"), "", "payment middle"), span(high, "", "payment high"));
        gateway.flush(Duration.ofSeconds(10));

        assertThat(delivered.stream().flatMap(delivery -> delivery.data().spans().stream()))
                .extracting(Span::name, Span::traceState)
                .containsExactlyInAnyOrder(
                        tuple("cart middle", "ot=th:8"),
                        tuple("slow start", ""), tuple("slow end", ""),
                        tuple("payment high", "ot=th:c"));
        assertThat(decisions("health", "dropped")).isEqualTo(1);
        assertThat(decisions("cart", "dropped")).isEqualTo(1);
        assertThat(decisions("remainder", "dropped")).isEqualTo(1);
    }

    @Test
    void theOldestTracesAreDecidedEarlyWhenTheMemoryIsFull() throws InterruptedException {
        var capacity = 64 * 1024;
        start(KEEP_ALL.withCapacityBytes(capacity));

        for (var trace = 1; trace <= 1_000; trace++) {
            submit(service("cart"), root(trace, "span " + trace));
            assertThat(metrics.gaugeValue("otlp4j.sampler.held.bytes")).isBetween(1L, (long) capacity);
        }
        assertThat(metrics.counterValue("otlp4j.sampler.early.traces")).isPositive().isLessThan(1_000);
        assertThat(deliveredNames()).startsWith("span 1", "span 2").doesNotContain("span 1000");

        gateway.close();
        assertThat(deliveredNames()).hasSize(1_000).doesNotHaveDuplicates();
    }

    @Test
    void sendersAreRefusedOnlyWhileNothingCanLeaveAndNothingAcceptedIsLost() throws InterruptedException {
        start(KEEP_ALL.withCapacityBytes(64 * 1024));
        destination = () -> DeliveryResult.throttled(Duration.ofMillis(100), "busy");

        var accepted = new ArrayList<String>();
        DeliveryResult result;
        do {
            var name = "span " + accepted.size();
            result = input.submit(traces(service("cart"), root(accepted.size() + 1, name)));
            if (result instanceof DeliveryResult.Accepted) {
                accepted.add(name);
            }
        } while (result instanceof DeliveryResult.Accepted);

        assertThat(result).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
            assertThat(rejected.isRetryable()).isTrue();
            assertThat(rejected.retryAfter()).isPositive();
        });
        assertThat(metrics.counterValue("otlp4j.processor.refused.items")).isEqualTo(1);

        delivered.clear();
        destination = DeliveryResult::accepted;
        await().until(() -> input.submit(traces(service("cart"), root(9_999, "after")))
                instanceof DeliveryResult.Accepted);
        gateway.close();
        accepted.add("after");
        assertThat(deliveredNames()).containsExactlyInAnyOrderElementsOf(accepted);
    }

    @Test
    void aSenderThatGivesUpWhileItMakesRoomLosesNothingOfTheOthers() throws Exception {
        start(KEEP_ALL.withCapacityBytes(16 * 1024));
        var delivering = new CountDownLatch(1);
        destination = () -> {
            delivering.countDown();
            new CountDownLatch(1).await();
            return DeliveryResult.accepted();
        };

        var accepted = new CopyOnWriteArrayList<String>();
        var sender = Thread.startVirtualThread(() -> {
            try {
                for (var trace = 1; ; trace++) {
                    submit(service("cart"), root(trace, "span " + trace));
                    accepted.add("span " + trace);
                }
            } catch (InterruptedException givenUp) {
                // The request in which it waits is not accepted.
            }
        });
        delivering.await();
        // Before the sender gives up, because the sampler may deliver on its own from then on.
        delivered.clear();
        destination = DeliveryResult::accepted;
        sender.interrupt();
        sender.join();

        gateway.close();
        assertThat(accepted).isNotEmpty();
        assertThat(deliveredNames()).containsExactlyInAnyOrderElementsOf(accepted);
    }

    @Test
    void aRequestLargerThanTheMemoryPassesOnItsOwn() throws InterruptedException {
        start(KEEP_ALL.withCapacityBytes(1));

        submit(service("cart"), root(1, "a"), root(2, "b"));
        submit(service("cart"), root(3, "c"));

        assertThat(deliveredNames()).containsExactly("a", "b");
    }

    @Test
    void theSpansOfClientsThatSentOtherHeadersLeaveApart() throws InterruptedException {
        start(KEEP_ALL);

        submit(client("acme", "100"), root(1, "a"));
        submit(client("globex", "100"), root(2, "b"));
        submit(client("acme", "200"), root(3, "c"));
        gateway.flush(Duration.ofSeconds(10));

        assertThat(delivered)
                .extracting(delivery -> delivery.client().header("x-tenant"), delivery -> names(delivery.data()))
                .containsExactlyInAnyOrder(
                        tuple(List.of("acme"), List.of("a", "c")), tuple(List.of("globex"), List.of("b")));
    }

    @Test
    void aClientWhoseSpansAreRefusedDoesNotHoldUpTheOthers() throws InterruptedException {
        start(KEEP_ALL);
        destination = () -> delivered.getLast().client().header("x-tenant").contains("acme")
                ? DeliveryResult.throttled(Duration.ofMinutes(1), "quota of acme")
                : DeliveryResult.accepted();

        submit(client("acme", "100"), root(1, "a"));
        submit(client("globex", "100"), root(2, "b"));
        clock.advance(Duration.ofSeconds(10));
        await().until(() -> deliveredNames().contains("b"));

        submit(client("globex", "100"), root(3, "c"));
        clock.advance(Duration.ofSeconds(10));
        await().until(() -> deliveredNames().contains("c"));
        assertThat(deliveredNames()).containsOnlyOnce("a");
        destination = DeliveryResult::accepted;
    }

    @Test
    void aFlushReportsWhatTheNextComponentRejectedForGood() throws InterruptedException {
        start(KEEP_ALL);
        destination = () -> DeliveryResult.permanent("no such project");
        submit(service("cart"), root(1, "a"), child(1, "b"));

        var report = gateway.flush(Duration.ofSeconds(10));

        assertThat(report.rejectedItems()).isEqualTo(2);
        assertThat(metrics.gaugeValue("otlp4j.sampler.held.bytes")).isZero();
        assertThat(gateway.flush(Duration.ofSeconds(10)).isSuccess()).isTrue();
    }

    @Test
    void tracesThatAreTooLargeTogetherLeaveInSmallerBatches() throws InterruptedException {
        start(KEEP_ALL);
        var accepted = new ArrayList<String>();
        destination = () -> {
            var data = delivered.getLast().data();
            if (data.spanCount() > 2) {
                return DeliveryResult.tooLarge("at most 2 spans");
            }
            accepted.addAll(names(data));
            return DeliveryResult.accepted();
        };
        submit(service("cart"), root(1, "a"));
        submit(service("cart"), root(2, "b"), child(2, "c"), child(2, "d"));
        submit(service("cart"), root(3, "e"), child(3, "f"));
        submit(service("cart"), root(4, "g"));

        var report = gateway.flush(Duration.ofSeconds(10));

        // Only the trace that is too large on its own is lost.
        assertThat(accepted).containsExactly("a", "e", "f", "g");
        assertThat(report.rejectedItems()).isEqualTo(3);
        assertThat(metrics.gaugeValue("otlp4j.sampler.held.bytes")).isZero();
    }

    @Test
    void aShutdownFailsWhenKeptTracesCannotBeDelivered() throws InterruptedException {
        start(KEEP_ALL);
        destination = () -> DeliveryResult.retryable("down");
        submit(service("cart"), root(1, "a"));

        assertThatThrownBy(() -> gateway.shutdown(Duration.ofMillis(500)))
                .isInstanceOf(GatewayLifecycleException.class)
                .hasStackTraceContaining("rejectedItems=1");
        gateway = null;
    }

    @Test
    void tracesStayWholeWhenManySendersCompeteForLittleMemory() throws Exception {
        var traces = 2_000;
        var requestsPerTrace = 4;
        start(TailSampler.of(TraceRule.keep("half", 0.5, _ -> true)).withCapacityBytes(256 * 1024));

        try (var senders = Executors.newVirtualThreadPerTaskExecutor()) {
            var sent = new ArrayList<Future<?>>();
            for (var trace = 1; trace <= traces; trace++) {
                for (var request = 0; request < requestsPerTrace; request++) {
                    // Every other trace has an id that a ratio of one half keeps.
                    var id = "%016x%s0%013x".formatted(trace, trace % 2 == 0 ? "00f" : "000", trace)
                            .substring(0, 32);
                    var span = span(id, request == 0 ? "" : "0102030405060708", trace + "/" + request);
                    sent.add(senders.submit(() -> {
                        submit(service("cart"), span);
                        return null;
                    }));
                }
            }
            for (var each : sent) {
                each.get();
            }
        }
        gateway.close();

        var spansPerTrace = delivered.stream().flatMap(delivery -> delivery.data().spans().stream())
                .collect(Collectors.groupingBy(Span::traceId, Collectors.mapping(Span::name, Collectors.toList())));
        assertThat(spansPerTrace).hasSize(traces / 2);
        assertThat(spansPerTrace.values())
                .allSatisfy(names -> assertThat(names).hasSize(requestsPerTrace).doesNotHaveDuplicates());
        assertThat(metrics.gaugeValue("otlp4j.sampler.held.bytes")).isZero();
    }

    private void start(TailSampler sampler) {
        var builder = Gateway.builder().clock(clock).reportMetrics(metrics);
        var app = builder.input(TRACES);
        builder.traces().from(app).via(sampler).to(ExporterFactory.ofConsumer("capture", (context, payload) -> {
            delivered.add(new Delivery(context.metadata(), (TracesData) payload.data()));
            return destination.call();
        }));
        gateway = builder.start();
        input = gateway.input(app);
    }

    private void submit(Resource resource, Span... spans) throws InterruptedException {
        assertThat(input.submit(traces(resource, spans))).isInstanceOf(DeliveryResult.Accepted.class);
    }

    private void submit(ConsumeContext context, Span... spans) throws InterruptedException {
        assertThat(input.submit(traces(service("cart"), spans), context))
                .isInstanceOf(DeliveryResult.Accepted.class);
    }

    private static ConsumeContext client(String tenant, String contentLength) {
        return ConsumeContext.of(
                new ClientMetadata(Map.of("x-tenant", List.of(tenant), "content-length", List.of(contentLength))),
                Deadline.never());
    }

    private long decisions(String rule, String decision) {
        return metrics.counterValue("otlp4j.sampler.traces", Map.of(
                "otlp4j.component", "tail_sampler/traces", "otlp4j.signal", "traces",
                "otlp4j.rule", rule, "otlp4j.decision", decision));
    }

    private List<String> deliveredNames() {
        return delivered.stream().flatMap(delivery -> names(delivery.data()).stream()).toList();
    }

    private static List<String> names(TracesData data) {
        return data.spans().stream().map(Span::name).toList();
    }

    private static List<String> names(TracesData.ResourceSpans group) {
        return names(new TracesData(List.of(group)));
    }

    private static TracesData traces(Resource resource, Span... spans) {
        return TracesData.of(resource, InstrumentationScope.EMPTY, spans);
    }

    private static Resource service(String name) {
        return Resource.ofService(name);
    }

    private static Span root(int trace, String name) {
        return span("%032x".formatted(trace), "", name);
    }

    private static Span child(int trace, String name) {
        return span("%032x".formatted(trace), "0102030405060708", name);
    }

    private static Span span(String traceId, String parent, String name) {
        return Span.builder().traceId(traceId).spanId("1112131415161718").parentSpanId(parent).name(name)
                .kind(Span.Kind.SERVER).startEpochNanos(1_000L).endEpochNanos(2_000L).build();
    }

    private static Span failed(Span span) {
        return span.toBuilder().status(Span.Status.error("")).build();
    }

    private static Span lasting(Duration duration, Span span) {
        return span.toBuilder().endEpochNanos(span.startEpochNanos() + duration.toNanos()).build();
    }

    /// A clock that stands still until a test moves it.
    private static final class SettableClock extends Clock {

        private volatile Instant now = Instant.parse("2026-01-01T00:00:00Z");

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
        }
    }
}
