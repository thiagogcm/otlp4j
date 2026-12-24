package dev.nthings.otlp4j.components.connector;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.AttributeValue;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.HistogramPoint;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.Metric.AggregationTemporality;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayLifecycleException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.assertj.core.data.Offset;
import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/// Runs the span metrics connector in a gateway, between an application input and a capturing exporter.
@DisplayName("Span metrics connector")
@Timeout(30)
class SpanMetricsConnectorTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private final SettableClock clock = new SettableClock();
    private final List<MetricsData> emitted = new CopyOnWriteArrayList<>();
    private volatile Supplier<DeliveryResult> destination = DeliveryResult::accepted;
    private Gateway gateway;
    private TelemetryInput<TracesData> spans;

    @AfterEach
    void stop() {
        if (gateway == null) {
            return;
        }
        try {
            gateway.shutdown(Duration.ofSeconds(10));
        } catch (GatewayLifecycleException expected) {
            // Some tests leave a destination that rejects the last window.
        }
    }

    @DisplayName("reports the calls, errors, and durations of each operation of a service across its instances")
    @Test
    void reportsRateErrorsAndDuration() throws InterruptedException {
        start(SpanMetrics.defaults()
                .withDurationBounds(Duration.ofMillis(10), Duration.ofMillis(100), Duration.ofSeconds(1)));

        submit(checkoutInstance("a"),
                span("GET /cart", Span.Kind.SERVER, Span.Status.Code.UNSET, Duration.ofMillis(3)),
                span("GET /cart", Span.Kind.SERVER, Span.Status.Code.UNSET, Duration.ofMillis(10)),
                span("GET /cart", Span.Kind.SERVER, Span.Status.Code.ERROR, Duration.ofSeconds(2)));
        submit(checkoutInstance("b"),
                span("GET /cart", Span.Kind.SERVER, Span.Status.Code.UNSET, Duration.ofMillis(40)));
        submit(service("billing"),
                span("charge", Span.Kind.CLIENT, Span.Status.Code.OK, Duration.ofMillis(700)));
        flush();

        var metrics = emitted.getFirst();
        assertThat(metrics.resourceMetrics()).extracting(group -> group.resource().attributes())
                .containsExactlyInAnyOrder(
                        Attributes.builder().put("service.namespace", "shop").put("service.name", "checkout").build(),
                        Attributes.of("service.name", "billing"));
        assertThat(calls(metrics))
                .extracting(
                        point -> text(point.attributes(), "service.name"),
                        point -> text(point.attributes(), "span.name"),
                        point -> text(point.attributes(), "span.kind"),
                        point -> text(point.attributes(), "status.code"),
                        SpanMetricsConnectorTest::value)
                .containsExactlyInAnyOrder(
                        tuple("checkout", "GET /cart", "SPAN_KIND_SERVER", "STATUS_CODE_UNSET", 3L),
                        tuple("checkout", "GET /cart", "SPAN_KIND_SERVER", "STATUS_CODE_ERROR", 1L),
                        tuple("billing", "charge", "SPAN_KIND_CLIENT", "STATUS_CODE_OK", 1L));
        assertThat(durations(metrics))
                .allSatisfy(point -> assertThat(point.explicitBounds()).containsExactly(0.01, 0.1, 1.0))
                .extracting(
                        point -> text(point.attributes(), "service.name"),
                        point -> text(point.attributes(), "status.code"),
                        HistogramPoint::count,
                        HistogramPoint::bucketCounts)
                .containsExactlyInAnyOrder(
                        tuple("checkout", "STATUS_CODE_UNSET", 3L, List.of(2L, 1L, 0L, 0L)),
                        tuple("checkout", "STATUS_CODE_ERROR", 1L, List.of(0L, 0L, 0L, 1L)),
                        tuple("billing", "STATUS_CODE_OK", 1L, List.of(0L, 0L, 1L, 0L)));
        assertThat(durations(metrics).stream().mapToDouble(point -> point.sum().orElseThrow()).sum())
                .isCloseTo(2.753, Offset.offset(1e-9));
    }

    @DisplayName("cumulative points keep growing from one start, also through an interval without spans")
    @Test
    void cumulativePointsGrowFromOneStart() throws InterruptedException {
        start(SpanMetrics.defaults());

        submit(service("checkout"), span("pay"), span("pay"));
        flushAt(minute(1));
        submit(service("checkout"), span("pay"));
        flushAt(minute(2));
        flushAt(minute(3));

        assertThat(emitted).flatExtracting(SpanMetricsConnectorTest::windows).containsExactly(
                tuple(T0, minute(1), 2L),
                tuple(T0, minute(2), 3L),
                tuple(T0, minute(3), 3L));
    }

    @DisplayName("delta points cover only their own window, and a window without spans emits nothing")
    @Test
    void deltaPointsCoverTheirOwnWindow() throws InterruptedException {
        start(SpanMetrics.defaults().withTemporality(AggregationTemporality.DELTA));

        submit(service("checkout"), span("pay"), span("pay"));
        flushAt(minute(1));
        flushAt(minute(2));
        submit(service("checkout"), span("pay"));
        flushAt(minute(3));

        assertThat(emitted).flatExtracting(SpanMetricsConnectorTest::windows).containsExactly(
                tuple(T0, minute(1), 2L),
                tuple(minute(2), minute(3), 1L));
    }

    @DisplayName("a delta window the destination refuses for now is part of the next one")
    @Test
    void retryablyRefusedDeltaIsMergedIntoTheNext() throws InterruptedException {
        start(SpanMetrics.defaults().withTemporality(AggregationTemporality.DELTA));

        destination = () -> DeliveryResult.retryable("queue full");
        submit(service("checkout"), span("pay"), span("pay"));
        assertThat(flushAt(minute(1)).isSuccess()).isFalse();

        destination = DeliveryResult::accepted;
        submit(service("checkout"), span("pay"));
        assertThat(flushAt(minute(2)).isSuccess()).isTrue();

        assertThat(windows(emitted.getLast())).containsExactly(tuple(T0, minute(2), 3L));
    }

    @DisplayName("a delta window whose emission is interrupted is part of the next one")
    @Test
    void interruptedDeltaIsMergedIntoTheNext() throws Exception {
        var entered = new CountDownLatch(1);
        var connector = SpanMetrics.defaults().withTemporality(AggregationTemporality.DELTA)
                .create(ComponentContext.of("span_metrics"), (_, payload) -> {
                    if (entered.getCount() > 0) {
                        entered.countDown();
                        new CountDownLatch(1).await();
                    }
                    emitted.add(payload.data());
                    return DeliveryResult.accepted();
                });
        connector.consume(ConsumeContext.defaults(), Payload.of(TracesData.of(
                service("checkout"), InstrumentationScope.EMPTY, span("pay"), span("pay"))));
        var flush = new FutureTask<>(() -> connector.flush(TimeBudget.of(Duration.ofSeconds(10))));
        var flusher = Thread.ofVirtual().start(flush);
        entered.await();

        flusher.interrupt();

        assertThatThrownBy(flush::get).hasCauseInstanceOf(InterruptedException.class);
        assertThat(connector.flush(TimeBudget.of(Duration.ofSeconds(10))).isSuccess()).isTrue();
        assertThat(emitted).flatExtracting(SpanMetricsConnectorTest::calls)
                .extracting(SpanMetricsConnectorTest::value).containsExactly(2L);
    }

    @DisplayName("a destination that refuses the last window makes the shutdown fail")
    @Test
    void refusedLastWindowFailsTheShutdown() throws InterruptedException {
        start(SpanMetrics.defaults());
        submit(service("checkout"), span("pay"));

        destination = () -> DeliveryResult.permanent("unauthorized");

        assertThatThrownBy(gateway::close).hasStackTraceContaining("unauthorized");
    }

    @DisplayName("a shutdown that runs out of time during an emission still emits the last window")
    @Test
    void lastWindowIsEmittedAfterTheShutdownTimedOut() throws InterruptedException {
        var delivering = new CountDownLatch(1);
        var answered = new CompletableFuture<Void>();
        destination = () -> {
            delivering.countDown();
            answered.join();
            return DeliveryResult.accepted();
        };
        start(SpanMetrics.defaults()
                .withTemporality(AggregationTemporality.DELTA)
                .withInterval(Duration.ofMillis(1)));

        submit(service("checkout"), span("pay"));
        await().until(() -> delivering.getCount() == 0);
        submit(service("checkout"), span("refund"));
        assertThatThrownBy(() -> gateway.shutdown(Duration.ofMillis(100)))
                .hasCauseInstanceOf(TimeoutException.class);
        answered.complete(null);

        await().untilAsserted(() -> assertThat(emitted).flatExtracting(SpanMetricsConnectorTest::calls)
                .extracting(point -> text(point.attributes(), "span.name"))
                .containsExactly("pay", "refund"));
    }

    @DisplayName("spans beyond the series limit are counted in the overflow series")
    @Test
    void spansBeyondTheLimitOverflow() throws InterruptedException {
        start(SpanMetrics.defaults().withMaxSeries(2));

        submit(service("checkout"), span("a"));
        submit(service("checkout"), span("b"));
        submit(service("checkout"), span("GET /cart/1"), span("GET /cart/2"), span("a"));
        flush();

        assertThat(calls(emitted.getFirst()))
                .extracting(
                        point -> text(point.attributes(), "span.name"),
                        point -> point.attributes().get("otel.metric.overflow"),
                        SpanMetricsConnectorTest::value)
                .containsExactlyInAnyOrder(
                        tuple("a", null, 2L),
                        tuple("b", null, 1L),
                        tuple(null, AttributeValue.of(true), 2L));
    }

    @DisplayName("a cumulative series ends after its expiration and starts anew with its next span")
    @Test
    void idleSeriesEndsAndStartsAnew() throws InterruptedException {
        start(SpanMetrics.defaults().withSeriesExpiration(Duration.ofMinutes(2)));

        submit(service("checkout"), span("pay"), span("pay"));
        flushAt(minute(1));
        flushAt(minute(2));
        flushAt(minute(3));
        submit(service("checkout"), span("pay"));
        flushAt(minute(4));

        assertThat(emitted).flatExtracting(SpanMetricsConnectorTest::windows).containsExactly(
                tuple(T0, minute(1), 2L),
                tuple(T0, minute(2), 2L),
                tuple(minute(3), minute(4), 1L));
    }

    @DisplayName("a series that expires while the destination is down is kept until its last values are delivered")
    @Test
    void expiredSeriesIsKeptUntilDelivered() throws InterruptedException {
        start(SpanMetrics.defaults().withSeriesExpiration(Duration.ofMinutes(2)));

        submit(service("checkout"), span("pay"), span("pay"));
        destination = () -> DeliveryResult.retryable("connection refused");
        flushAt(minute(1));
        flushAt(minute(3));

        destination = DeliveryResult::accepted;
        emitted.clear();
        flushAt(minute(4));
        flushAt(minute(5));

        assertThat(emitted).flatExtracting(SpanMetricsConnectorTest::windows)
                .containsExactly(tuple(T0, minute(4), 2L));
    }

    @DisplayName("dimensions come from the span, or else from its resource")
    @Test
    void dimensionsComeFromTheSpanOrItsResource() throws InterruptedException {
        start(SpanMetrics.defaults().withDimensions("http.route", "deployment.environment.name"));

        var routed = span("GET").toBuilder()
                .attributes(Attributes.builder().put("http.route", "/cart").put("user.id", "42").build())
                .build();
        submit(service("checkout").withAttribute("deployment.environment.name", AttributeValue.of("staging")),
                routed, span("GET"));
        flush();

        assertThat(calls(emitted.getFirst()))
                .allSatisfy(point -> assertThat(point.attributes().contains("user.id")).isFalse())
                .extracting(
                        point -> text(point.attributes(), "http.route"),
                        point -> text(point.attributes(), "deployment.environment.name"),
                        SpanMetricsConnectorTest::value)
                .containsExactlyInAnyOrder(tuple("/cart", "staging", 1L), tuple(null, "staging", 1L));
    }

    @DisplayName("counts every span once while periodic emissions and the shutdown race with submissions")
    @Test
    void countsEverySpanOnceUnderConcurrency() throws InterruptedException {
        start(SpanMetrics.defaults()
                .withTemporality(AggregationTemporality.DELTA)
                .withInterval(Duration.ofMillis(1)));

        try (var senders = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var sender = 0; sender < 8; sender++) {
                senders.submit(() -> {
                    for (var batch = 0; batch < 500; batch++) {
                        submit(service("checkout"), span("pay"), span("refund"));
                    }
                    return null;
                });
            }
        }
        await().until(() -> !emitted.isEmpty());
        gateway.close();

        assertThat(emitted.stream().flatMap(metrics -> calls(metrics).stream())
                .mapToLong(SpanMetricsConnectorTest::value).sum()).isEqualTo(8 * 500 * 2);
    }

    private void start(SpanMetrics settings) {
        var builder = Gateway.builder().clock(clock);
        var app = builder.input(TRACES);
        var spanMetrics = builder.connector(settings);
        builder.traces().from(app).to(spanMetrics);
        builder.metrics().from(spanMetrics).to(ExporterFactory.ofConsumer("capture", (_, metrics) -> {
            emitted.add((MetricsData) metrics.data());
            return destination.get();
        }));
        gateway = builder.start();
        spans = gateway.input(app);
    }

    private void submit(Resource resource, Span... batch) throws InterruptedException {
        var result = spans.submit(TracesData.of(resource, InstrumentationScope.EMPTY, batch));
        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);
    }

    private FlushReport flushAt(Instant time) {
        clock.now = time;
        return flush();
    }

    private FlushReport flush() {
        return gateway.flush(Duration.ofSeconds(10));
    }

    private static Instant minute(int minutes) {
        return T0.plus(Duration.ofMinutes(minutes));
    }

    private static Resource service(String name) {
        return Resource.ofService(name);
    }

    private static Resource checkoutInstance(String instance) {
        return service("checkout")
                .withAttribute("service.namespace", AttributeValue.of("shop"))
                .withAttribute("service.instance.id", AttributeValue.of(instance));
    }

    private static Span span(String name) {
        return span(name, Span.Kind.SERVER, Span.Status.Code.UNSET, Duration.ofMillis(5));
    }

    private static Span span(String name, Span.Kind kind, Span.Status.Code status, Duration duration) {
        return Span.builder()
                .traceId("0102030405060708090a0b0c0d0e0f10")
                .spanId("0102030405060708")
                .name(name)
                .kind(kind)
                .status(new Span.Status(status, ""))
                .startEpochNanos(1_000L)
                .endEpochNanos(1_000L + duration.toNanos())
                .build();
    }

    private static List<NumberPoint> calls(MetricsData metrics) {
        return metrics.metrics().stream()
                .filter(metric -> metric.name().equals("traces.span.metrics.calls"))
                .flatMap(metric -> ((Metric.Sum) metric.data()).points().stream())
                .toList();
    }

    private static List<HistogramPoint> durations(MetricsData metrics) {
        return metrics.metrics().stream()
                .filter(metric -> metric.name().equals("traces.span.metrics.duration"))
                .flatMap(metric -> ((Metric.Histogram) metric.data()).points().stream())
                .toList();
    }

    /// The start, end, and value of every point of the calls metric.
    private static List<Tuple> windows(MetricsData metrics) {
        return calls(metrics).stream()
                .map(point -> tuple(time(point.startEpochNanos()), time(point.epochNanos()), value(point)))
                .toList();
    }

    private static Instant time(long epochNanos) {
        return Instant.EPOCH.plusNanos(epochNanos);
    }

    private static long value(NumberPoint point) {
        return ((NumberPoint.LongValue) point.value()).value();
    }

    private static String text(Attributes attributes, String key) {
        return attributes.getString(key);
    }

    /// A clock that stands still until a test sets it.
    private static final class SettableClock extends Clock {

        private volatile Instant now = T0;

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
