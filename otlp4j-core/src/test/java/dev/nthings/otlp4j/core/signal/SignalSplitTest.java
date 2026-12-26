package dev.nthings.otlp4j.core.signal;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.NumberPoint;
import dev.nthings.otlp4j.model.Profile;
import dev.nthings.otlp4j.model.ProfileId;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SignalSplitTest {

    @Test
    @DisplayName("a batch at or under the cap retains its contents")
    void atOrUnderCapReturnsSameBatch() {
        var batch = traces(5);
        assertThat(Signal.TRACES.split(batch, 5)).containsExactly(batch);
        assertThat(Signal.TRACES.split(batch, 8)).containsExactly(batch);
        assertThat(Signal.TRACES.split(new TracesData(List.of()), 4))
                .containsExactly(new TracesData(List.of()));
    }

    @Test
    @DisplayName("traces split into item-capped sub-batches, preserving totals and wire order")
    void tracesSplit() {
        var batch = traces(10);
        var parts = Signal.TRACES.split(batch, 3);

        assertThat(parts).hasSize(4);
        assertThat(parts).allSatisfy(p -> assertThat(p.itemCount()).isLessThanOrEqualTo(3));
        assertThat(parts.stream().mapToLong(SignalData::itemCount).sum()).isEqualTo(10);

        var names = new ArrayList<String>();
        parts.forEach(p -> p.forEachSpan(s -> names.add(s.name())));
        assertThat(names).containsExactly("s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9");
    }

    @Test
    @DisplayName("traces split preserves resource and scope grouping across multiple resources")
    void tracesSplitMultipleResources() {
        var first = TracesData.of(resource("a"), InstrumentationScope.of("s1"), spans(0, 4)).resourceSpans();
        var second = TracesData.of(resource("b"), InstrumentationScope.of("s2"), spans(4, 8)).resourceSpans();
        var combined = new ArrayList<TracesData.ResourceSpans>();
        combined.addAll(first);
        combined.addAll(second);
        var batch = new TracesData(combined);

        var parts = Signal.TRACES.split(batch, 3);
        assertThat(parts.stream().mapToLong(SignalData::itemCount).sum()).isEqualTo(8);
        assertThat(parts).allSatisfy(p -> assertThat(p.itemCount()).isLessThanOrEqualTo(3));
        parts.forEach(p -> p.resourceSpans().forEach(rs -> rs.scopeSpans().forEach(ss -> {
            for (var span : ss.spans()) {
                var belongsToFirst = Integer.parseInt(span.name().substring(1)) < 4;
                assertThat(rs.resource().attributes().getString("service.name"))
                        .isEqualTo(belongsToFirst ? "a" : "b");
                assertThat(ss.scope().name()).isEqualTo(belongsToFirst ? "s1" : "s2");
            }
        })));
    }

    @Test
    @DisplayName("logs split into item-capped sub-batches, preserving totals")
    void logsSplit() {
        var records = new ArrayList<LogRecord>();
        for (var i = 0; i < 7; i++) {
            records.add(LogRecord.builder().eventName("e" + i).build());
        }
        var batch = LogsData.of(Resource.EMPTY, InstrumentationScope.of("lib"), records);

        var parts = Signal.LOGS.split(batch, 2);
        assertThat(parts).hasSize(4);
        assertThat(parts.stream().mapToLong(SignalData::itemCount).sum()).isEqualTo(7);
        assertThat(parts).allSatisfy(p -> assertThat(p.itemCount()).isLessThanOrEqualTo(2));
        assertThat(parts.stream().flatMap(p -> p.logRecords().stream()).map(LogRecord::eventName))
                .containsExactly("e0", "e1", "e2", "e3", "e4", "e5", "e6");
    }

    @Test
    @DisplayName("metrics split at the data-point level across metric variants, preserving point totals")
    void metricsSplitByDataPoint() {
        var gauge = Metric.builder().name("g").data(new Metric.Gauge(points(0, 4))).build();
        var sum = Metric.builder().name("s")
                .data(new Metric.Sum(points(4, 8), Metric.AggregationTemporality.DELTA, true)).build();
        var batch = MetricsData.of(Resource.EMPTY, InstrumentationScope.of("lib"), List.of(gauge, sum));
        assertThat(batch.dataPointCount()).isEqualTo(8);

        var parts = Signal.METRICS.split(batch, 3);
        assertThat(parts.stream().mapToLong(SignalData::itemCount).sum()).isEqualTo(8);
        assertThat(parts).allSatisfy(p -> assertThat(p.itemCount()).isLessThanOrEqualTo(3));
        var values = new ArrayList<NumberPoint.Value>();
        parts.forEach(part -> part.forEachMetric(metric -> {
            var points = switch (metric.data()) {
                case Metric.Gauge data -> data.points();
                case Metric.Sum data -> data.points();
                default -> throw new AssertionError("unexpected metric data");
            };
            points.forEach(point -> values.add(point.value()));
            assertThat(metric.name()).isEqualTo(metric.data() instanceof Metric.Gauge ? "g" : "s");
        }));
        assertThat(values).containsExactly(
                NumberPoint.longValue(0), NumberPoint.longValue(1), NumberPoint.longValue(2), NumberPoint.longValue(3),
                NumberPoint.longValue(4), NumberPoint.longValue(5), NumberPoint.longValue(6), NumberPoint.longValue(7));
    }

    @Test
    @DisplayName("metrics split preserves a zero-point (DATA_NOT_SET) metric interspersed with data")
    void metricsSplitPreservesNoDataMetric() {
        var head = Metric.builder().name("g").data(new Metric.Gauge(points(0, 4))).build();
        var empty = Metric.builder().name("nodata").build();
        var tail = Metric.builder().name("h")
                .data(new Metric.Histogram(List.of(), Metric.AggregationTemporality.CUMULATIVE)).build();
        var full = Metric.builder().name("g2").data(new Metric.Gauge(points(4, 8))).build();
        var batch = MetricsData.of(
                Resource.EMPTY, InstrumentationScope.of("lib"), List.of(head, empty, tail, full));

        var parts = Signal.METRICS.split(batch, 3);
        assertThat(parts.stream().mapToLong(SignalData::itemCount).sum()).isEqualTo(8);
        var allMetrics = parts.stream().flatMap(p -> p.metrics().stream()).toList();
        assertThat(allMetrics.stream().filter(m -> m.data() instanceof Metric.NoData).toList()).containsExactly(empty);
        assertThat(allMetrics.stream().filter(m -> m.name().equals("h")).toList()).containsExactly(tail);
    }

    @Test
    @DisplayName("what follows each other in one group stays in one group")
    void partsRepeatEachGroupOnce() {
        var scopes = List.of("s1", "s2").stream()
                .map(name -> new MetricsData.ScopeMetrics(InstrumentationScope.of(name), "", List.of(
                        Metric.builder().name(name + "-a").data(new Metric.Gauge(points(0, 2))).build(),
                        Metric.builder().name(name + "-b").data(new Metric.Gauge(points(2, 5))).build())))
                .toList();
        var batch = new MetricsData(List.of(new MetricsData.ResourceMetrics(resource("a"), "url", scopes)));

        var parts = Signal.METRICS.split(batch, 8);

        assertThat(parts).hasSize(2);
        assertThat(parts.getFirst().resourceMetrics()).singleElement().satisfies(resource -> {
            assertThat(resource.schemaUrl()).isEqualTo("url");
            assertThat(resource.scopeMetrics()).hasSize(2);
            assertThat(resource.scopeMetrics().getFirst()).isEqualTo(scopes.getFirst());
            assertThat(resource.scopeMetrics().getLast().metrics()).extracting(Metric::name)
                    .containsExactly("s2-a", "s2-b");
        });
        assertThat(parts.getLast().metrics()).singleElement()
                .satisfies(metric -> assertThat(metric.data().points()).hasSize(2));
    }

    @Test
    @DisplayName("profiles split keeps every profile with its resource and scope")
    void profilesSplit() {
        var ids = new ArrayList<ProfileId>();
        var profiles = new ArrayList<Profile>();
        for (var i = 0; i < 5; i++) {
            var id = new ProfileId(0, i);
            ids.add(id);
            profiles.add(Profile.builder().profileId(id).build());
        }
        var scope = InstrumentationScope.of("lib");
        var batch = ProfilesData.of(Resource.EMPTY, scope, profiles);

        var parts = Signal.PROFILES.split(batch, 2);

        assertThat(parts).hasSize(3);
        assertThat(parts).allSatisfy(part -> assertThat(part.resourceProfiles().getFirst().scopeProfiles())
                .singleElement().satisfies(group -> assertThat(group.scope()).isEqualTo(scope)));
        assertThat(parts.stream().flatMap(p -> p.profiles().stream()).map(Profile::profileId))
                .containsExactlyElementsOf(ids);
    }

    private static TracesData traces(int n) {
        return TracesData.of(Resource.EMPTY, InstrumentationScope.of("lib"), spans(0, n));
    }

    private static List<Span> spans(int from, int to) {
        var spans = new ArrayList<Span>();
        for (var i = from; i < to; i++) {
            spans.add(Span.builder().name("s" + i).build());
        }
        return spans;
    }

    private static List<NumberPoint> points(int from, int to) {
        var points = new ArrayList<NumberPoint>();
        for (var i = from; i < to; i++) {
            points.add(NumberPoint.of(Attributes.empty(), i, NumberPoint.longValue(i)));
        }
        return points;
    }

    private static Resource resource(String service) {
        return Resource.of(Attributes.builder().put("service.name", service).build());
    }
}
