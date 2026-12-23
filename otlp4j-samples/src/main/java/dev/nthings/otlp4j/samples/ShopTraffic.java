package dev.nthings.otlp4j.samples;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.LogRecord.Severity;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.Metric.AggregationTemporality;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.Profile;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.random.RandomGenerator;

/// The telemetry of a small shop: a `checkout` service that charges orders through a `payment` service,
/// and a `synthetic-monitor` that probes it. Orders fail at a fixed rate, and a failed order has an error
/// on its spans and an error log with the same trace id.
///
/// Not thread-safe: one thread generates the traffic.
final class ShopTraffic {

    static final String MONITOR_SERVICE = "synthetic-monitor";
    static final String ENDUSER_ID = "enduser.id";
    static final String ORDERS_METRIC = "shop.orders";

    private static final String CHECKOUT = "checkout";
    private static final String PAYMENT = "payment";
    private static final double FAILURE_RATE = 0.05;
    private static final InstrumentationScope SCOPE = InstrumentationScope.of("otlp4j-demo", "1.0.0");
    private static final Span.Status DECLINED = new Span.Status(Span.Status.Code.ERROR, "card declined");

    /// The traces and the logs of one order.
    record Order(TracesData traces, LogsData logs) {}

    private final RandomGenerator random;
    private final long startNanos = now();
    private long placed;
    private long failed;

    ShopTraffic(RandomGenerator random) {
        this.random = random;
    }

    /// Generates one order that ends now: four spans over two services, and one log record.
    Order order() {
        var traceId = HexFormat.of().toHexDigits(random.nextLong()) + spanId();
        var declined = random.nextDouble() < FAILURE_RATE;
        var status = declined ? DECLINED : Span.Status.UNSET;

        // Each caller adds its own time around the call that it makes.
        var query = millis(1, 20);
        var charge = query + millis(5, 60);
        var call = charge + millis(1, 5);
        var checkout = call + millis(5, 30);
        var end = now();

        var root = span(traceId, "", "POST /checkout", Span.Kind.SERVER, end - checkout, checkout)
                .attributes(Attributes.builder()
                        .put("http.request.method", "POST")
                        .put("http.route", "/checkout")
                        .put("http.response.status_code", declined ? 402 : 200)
                        .put(ENDUSER_ID, "user-" + random.nextInt(1_000) + "@example.com")
                        .build())
                .status(status)
                .build();
        var client = span(traceId, root.spanId(), "POST /charge", Span.Kind.CLIENT, end - call, call)
                .status(status)
                .build();
        var server = span(traceId, client.spanId(), "POST /charge", Span.Kind.SERVER, end - charge, charge)
                .status(status)
                .build();
        var insert = span(traceId, server.spanId(), "INSERT payments", Span.Kind.CLIENT, end - query, query)
                .attributes(Attributes.builder().put("db.system.name", "postgresql").build())
                .build();

        var log = LogRecord.builder()
                .epochNanos(end)
                .observedEpochNanos(end)
                .severity(declined ? Severity.ERROR : Severity.INFO)
                .severityText(declined ? "ERROR" : "INFO")
                .body(declined ? "card declined" : "payment accepted")
                .traceId(traceId)
                .spanId(server.spanId())
                .build();

        placed++;
        failed += declined ? 1 : 0;
        return new Order(
                new TracesData(List.of(
                        spans(CHECKOUT, List.of(root, client)), spans(PAYMENT, List.of(server, insert)))),
                LogsData.of(service(PAYMENT), SCOPE, List.of(log)));
    }

    /// Generates one probe of the monitor.
    TracesData probe() {
        var duration = millis(1, 3);
        var span = span(HexFormat.of().toHexDigits(random.nextLong()) + spanId(), "", "GET /health",
                Span.Kind.SERVER, now() - duration, duration).build();
        return new TracesData(List.of(spans(MONITOR_SERVICE, List.of(span))));
    }

    /// Reports the orders so far as a cumulative counter, and the open carts as a gauge.
    MetricsData metrics() {
        var now = now();
        var orders = Metric.builder()
                .name(ORDERS_METRIC)
                .description("Orders by outcome")
                .unit("{order}")
                .data(Metric.sum(AggregationTemporality.CUMULATIVE, true,
                        orders(now, "accepted", placed - failed), orders(now, "declined", failed)))
                .build();
        var carts = Metric.builder()
                .name("shop.carts.open")
                .description("Carts that are open")
                .unit("{cart}")
                .data(Metric.gauge(NumberPoint.of(
                        Attributes.empty(), now, NumberPoint.longValue(random.nextInt(20, 80)))))
                .build();
        return MetricsData.of(service(CHECKOUT), SCOPE, List.of(orders, carts));
    }

    /// Generates one CPU profile of the checkout service that covers the last ten seconds.
    ProfilesData profile() {
        var duration = TimeUnit.SECONDS.toNanos(10);
        var handler = line("dev.shop.Checkout.handle", "Checkout.java", 42);
        var samples = List.of(
                sample(line("dev.shop.Checkout.total", "Checkout.java", 77), handler),
                sample(line("dev.shop.PaymentClient.charge", "PaymentClient.java", 31), handler));
        var profile = Profile.builder()
                .profileId(HexFormat.of().toHexDigits(random.nextLong()) + spanId())
                .epochNanos(now() - duration)
                .durationNanos(duration)
                .sampleType(new Profile.ValueType("cpu", "nanoseconds"))
                .samples(samples)
                .build();
        return ProfilesData.of(service(CHECKOUT), SCOPE, List.of(profile));
    }

    private NumberPoint orders(long now, String outcome, long count) {
        return NumberPoint.of(Attributes.builder().put("shop.order.outcome", outcome).build(),
                startNanos, now, NumberPoint.longValue(count));
    }

    private Profile.Sample sample(Profile.Location... leafFirst) {
        return Profile.Sample.builder()
                .stack(new Profile.Stack(List.of(leafFirst)))
                .addValue(millis(10, 500))
                .build();
    }

    private static Profile.Location line(String function, String file, long line) {
        return Profile.Location.builder()
                .addLine(new Profile.Line(new Profile.Function(function, function, file, 0), line, 0))
                .build();
    }

    private Span.Builder span(
            String traceId, String parentSpanId, String name, Span.Kind kind, long start, long duration) {
        return Span.builder()
                .traceId(traceId)
                .spanId(spanId())
                .parentSpanId(parentSpanId)
                .name(name)
                .kind(kind)
                .startEpochNanos(start)
                .endEpochNanos(start + duration);
    }

    private static TracesData.ResourceSpans spans(String serviceName, List<Span> spans) {
        return new TracesData.ResourceSpans(
                service(serviceName), "", List.of(new TracesData.ScopeSpans(SCOPE, "", spans)));
    }

    private static Resource service(String name) {
        return Resource.of(Attributes.builder().put("service.name", name).build());
    }

    /// A span id must have a bit set, and so must the trace ids that end in one.
    private String spanId() {
        return HexFormat.of().toHexDigits(random.nextLong() | 1);
    }

    private long millis(int from, int to) {
        return random.nextLong(TimeUnit.MILLISECONDS.toNanos(from), TimeUnit.MILLISECONDS.toNanos(to));
    }

    private static long now() {
        var now = Instant.now();
        return TimeUnit.SECONDS.toNanos(now.getEpochSecond()) + now.getNano();
    }
}
