package dev.nthings.otlp4j.testing;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.DoubleValues;
import dev.nthings.otlp4j.model.ExponentialHistogramPoint;
import dev.nthings.otlp4j.model.HistogramPoint;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.LongValues;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.Profile;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.SummaryPoint;
import dev.nthings.otlp4j.model.TraceId;
import dev.nthings.otlp4j.model.TracesData;
import java.util.List;
import java.util.Map;

/// A batch of each signal with every field set.
public final class TransportFixtures {

    private TransportFixtures() {}

    public static ProfilesData profiles(Profile... profiles) {
        return ProfilesData.of(Resource.EMPTY, InstrumentationScope.EMPTY, List.of(profiles));
    }

    public static TracesData richTraceData() {
        var span = Span.builder()
                .traceId("0102030405060708090a0b0c0d0e0f10")
                .spanId("0102030405060708")
                .parentSpanId("1112131415161718")
                .traceState("vendor=abc")
                .flags(1)
                .name("GET /cart")
                .type("http.server.request")
                .kind(Span.Kind.SERVER)
                .startEpochNanos(1_000L)
                .endEpochNanos(2_000L)
                .attributes(Attributes.builder()
                        .put("http.method", "GET")
                        .put("http.status", 200L)
                        .build())
                .droppedAttributesCount(3)
                .addEvent(new Span.Event(
                        1_500L, "cache.miss", Attributes.builder().put("key", "cart:42").build(), 1))
                .droppedEventsCount(4)
                .addLink(new Span.Link(
                        TraceId.of("aabbccddeeff00112233445566778899"),
                        SpanId.of("aabbccddeeff0011"),
                        "vendor=xyz",
                        Attributes.builder().put("link.kind", "follows-from").build(),
                        5,
                        2))
                .droppedLinksCount(6)
                .status(new Span.Status(Span.Status.Code.ERROR, "boom"))
                .build();
        return new TracesData(List.of(new TracesData.ResourceSpans(
                new Resource(Attributes.builder().put("service.name", "checkout").build(), 7),
                "https://schema/resource",
                List.of(new TracesData.ScopeSpans(
                        new InstrumentationScope(
                                "otlp4j-test",
                                "1.0.0",
                                Attributes.builder().put("scope.attr", true).build(),
                                8),
                        "https://schema/scope",
                        List.of(span))))));
    }

    public static MetricsData richMetricsData() {
        var gauge = Metric.builder()
                .name("process.cpu.utilization")
                .description("CPU usage")
                .unit("1")
                .data(Metric.gauge(NumberPoint.of(
                        Attributes.builder().put("core", 0L).build(), 1_000L, 2_000L, 0.73)))
                .build();
        var sum = Metric.builder()
                .name("http.server.requests")
                .description("Request count")
                .unit("{request}")
                .data(new Metric.Sum(
                        List.of(NumberPoint.of(Attributes.empty(), 1_000L, 2_000L, 125L)),
                        Metric.AggregationTemporality.CUMULATIVE,
                        true))
                .metadata(Attributes.builder().put("meta", "x").build())
                .build();
        var histogram = Metric.builder()
                .name("http.request.duration")
                .unit("ms")
                .data(new Metric.Histogram(
                        List.of(HistogramPoint.builder()
                                .attributes(Attributes.builder().put("route", "/cart").build())
                                .startEpochNanos(1_000L)
                                .epochNanos(2_000L)
                                .count(10L)
                                .sum(123.4)
                                .bucketCounts(LongValues.of(2, 3, 5))
                                .explicitBounds(DoubleValues.of(1, 10))
                                .min(0.5)
                                .max(99.9)
                                .build()),
                        Metric.AggregationTemporality.CUMULATIVE))
                .build();
        var exponential = Metric.builder()
                .name("db.query.duration")
                .data(new Metric.ExponentialHistogram(
                        List.of(ExponentialHistogramPoint.builder()
                                .startEpochNanos(1_000L)
                                .epochNanos(2_000L)
                                .count(7L)
                                .sum(50)
                                .scale(2)
                                .zeroCount(1L)
                                .positive(new ExponentialHistogramPoint.Buckets(0, LongValues.of(1, 2, 1)))
                                .build()),
                        Metric.AggregationTemporality.DELTA))
                .build();
        var summary = Metric.builder()
                .name("rpc.duration")
                .data(new Metric.Summary(List.of(new SummaryPoint(
                        Attributes.empty(),
                        1_000L,
                        2_000L,
                        100L,
                        543.2,
                        List.of(
                                new SummaryPoint.Quantile(0.5, 10.0),
                                new SummaryPoint.Quantile(0.99, 99.0)),
                        0))))
                .build();
        return Fixtures.metricsData(gauge, sum, histogram, exponential, summary);
    }

    public static LogsData richLogsData() {
        var record = LogRecord.builder()
                .epochNanos(1_700_000_000_000_000_000L)
                .observedEpochNanos(1_700_000_000_000_000_001L)
                .severity(LogRecord.Severity.ERROR)
                .severityText("ERROR")
                .body("payment gateway timeout")
                .attributes(Attributes.builder().put("error.code", 504L).build())
                .droppedAttributesCount(2)
                .flags(1)
                .traceId("0102030405060708090a0b0c0d0e0f10")
                .spanId("0102030405060708")
                .eventName("payment.failed")
                .build();
        return Fixtures.logsData(record);
    }

    /// Has samples of each shape, a link, inlined frames, a mapping, and units at every level that takes them.
    public static ProfilesData profilesData() {
        var mapping = Profile.Mapping.builder()
                .memoryStart(0x1000L)
                .memoryLimit(0x9000L)
                .fileOffset(0x100L)
                .filename("/usr/bin/checkout")
                .attributes(Attributes.builder().put("process.executable.build_id.gnu", "abc123").build())
                .build();
        var inlined = new Profile.Function("memcpy", "__memcpy_avx", "memcpy.c", 10L);
        var caller = new Profile.Function("handle", "_ZN6handleEv", "handler.cc", 40L);
        var leaf = Profile.Location.builder()
                .mapping(mapping)
                .address(0x1234L)
                .addLine(new Profile.Line(inlined, 12L, 3L))
                .addLine(new Profile.Line(caller, 44L, 9L))
                .attributes(Attributes.builder().put("profile.frame.type", "native").build())
                .build();
        var root = Profile.Location.builder().mapping(mapping).address(0x2000L).build();
        var stack = new Profile.Stack(List.of(leaf, root));
        var link = new Profile.Link(TraceId.of("0102030405060708090a0b0c0d0e0f10"), SpanId.of("0102030405060708"));
        var heap = Attributes.builder().put("allocation_size", 128L).put("thread.name", "worker").build();
        return profiles(Profile.builder()
                .profileId("0102030405060708090a0b0c0d0e0f10")
                .epochNanos(1_700_000_000_000_000_000L)
                .durationNanos(5_000_000L)
                .sampleType(new Profile.ValueType("cpu", "nanoseconds"))
                .periodType(new Profile.ValueType("cpu", "milliseconds"))
                .period(10L)
                .addSample(Profile.Sample.builder().stack(stack).link(link).addValue(30L).build())
                .addSample(Profile.Sample.builder()
                        .stack(stack)
                        .attributes(heap)
                        .attributeUnits(Map.of("allocation_size", "By"))
                        .addTimestamp(1_700_000_000_000_000_100L)
                        .addTimestamp(1_700_000_000_000_000_200L)
                        .build())
                .addSample(Profile.Sample.builder()
                        .addValue(1L)
                        .addValue(2L)
                        .addTimestamp(1_700_000_000_000_000_300L)
                        .addTimestamp(1_700_000_000_000_000_400L)
                        .build())
                .attributes(Attributes.builder().put("pprof.profile.comment", "nightly").build())
                .droppedAttributesCount(4)
                .originalPayloadFormat("pprof")
                .originalPayload(new byte[] {1, 2, 3})
                .build());
    }
}
