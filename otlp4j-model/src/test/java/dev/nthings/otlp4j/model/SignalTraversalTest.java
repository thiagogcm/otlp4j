package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/// Tests for the allocation-free traversal and item-count helpers on each
/// signal batch: `forEachSpan`/`spanCount` and their metric, log, and profile
/// counterparts. Each helper must visit (or count) the same items in the same
/// order as the flattened accessor, across a multi-resource/multi-scope batch
/// including empty scopes.
@DisplayName("Signal traversal and count helpers")
class SignalTraversalTest {

    @Nested
    @DisplayName("TracesData")
    class Traces {

        private final TracesData data = new TracesData(List.of(
                new TracesData.ResourceSpans(
                        Resource.EMPTY,
                        "",
                        List.of(
                                new TracesData.ScopeSpans(
                                        InstrumentationScope.of("s1"), "", List.of(span("a"), span("b"))),
                                new TracesData.ScopeSpans(InstrumentationScope.of("s2"), "", List.of()),
                                new TracesData.ScopeSpans(InstrumentationScope.of("s3"), "", List.of(span("c"))))),
                // A resource with zero scopes: the outer loop must skip it without visiting
                // anything.
                new TracesData.ResourceSpans(Resource.EMPTY, "", List.of()),
                new TracesData.ResourceSpans(
                        Resource.EMPTY,
                        "",
                        List.of(new TracesData.ScopeSpans(
                                InstrumentationScope.of("s4"), "", List.of(span("d"), span("e")))))));

        @DisplayName("forEachSpan visits every span in flattened order")
        @Test
        void forEachSpanVisitsEverySpanInFlattenedOrder() {
            var visited = new ArrayList<Span>();

            data.forEachSpan(visited::add);

            assertThat(visited).containsExactlyElementsOf(data.spans());
            assertThat(visited).extracting(Span::name).containsExactly("a", "b", "c", "d", "e");
        }

        @DisplayName("spanCount equals the flattened span count")
        @Test
        void spanCountEqualsFlattenedSpanCount() {
            assertThat(data.spanCount()).isEqualTo(5);
        }

        private static Span span(String name) {
            return Span.builder().name(name).build();
        }
    }

    @Nested
    @DisplayName("MetricsData")
    class Metrics {

        private final MetricsData data = new MetricsData(List.of(
                new MetricsData.ResourceMetrics(
                        Resource.EMPTY,
                        "",
                        List.of(
                                new MetricsData.ScopeMetrics(
                                        InstrumentationScope.of("s1"), "", List.of(metric("a"), metric("b"))),
                                new MetricsData.ScopeMetrics(InstrumentationScope.of("s2"), "", List.of()))),
                new MetricsData.ResourceMetrics(
                        Resource.EMPTY,
                        "",
                        List.of(new MetricsData.ScopeMetrics(
                                InstrumentationScope.of("s3"), "", List.of(metric("c")))))));

        @DisplayName("forEachMetric visits every metric in flattened order")
        @Test
        void forEachMetricVisitsEveryMetricInFlattenedOrder() {
            var visited = new ArrayList<Metric>();

            data.forEachMetric(visited::add);

            assertThat(visited).containsExactlyElementsOf(data.metrics());
            assertThat(visited).extracting(Metric::name).containsExactly("a", "b", "c");
        }

        @DisplayName("dataPointCount walks every Metric.Data kind")
        @Test
        void dataPointCountWalksEveryDataKind() {
            var point = new NumberPoint(Attributes.empty(), 0L, 1L, NumberPoint.longValue(1L), 0L, List.of());
            var histogram = HistogramPoint.builder().epochNanos(1).count(1).build();
            var exponential = ExponentialHistogramPoint.builder().epochNanos(1).count(1).zeroCount(1).build();
            var summary = SummaryPoint.builder().epochNanos(1).count(1).sum(1).build();
            var rich = MetricsData.of(Resource.EMPTY, InstrumentationScope.of("s"), List.of(
                    Metric.builder().name("g").data(new Metric.Gauge(List.of(point))).build(),
                    Metric.builder().name("s")
                            .data(new Metric.Sum(List.of(point, point), Metric.AggregationTemporality.DELTA, true)).build(),
                    Metric.builder().name("h")
                            .data(new Metric.Histogram(List.of(histogram, histogram, histogram), Metric.AggregationTemporality.CUMULATIVE)).build(),
                    Metric.builder().name("e")
                            .data(new Metric.ExponentialHistogram(List.of(exponential, exponential, exponential, exponential), Metric.AggregationTemporality.DELTA))
                            .build(),
                    Metric.builder().name("su").data(new Metric.Summary(List.of(summary, summary, summary, summary, summary))).build(),
                    Metric.builder().name("nodata").build()));
            assertThat(rich.dataPointCount()).isEqualTo(15L);
        }

        private static Metric metric(String name) {
            return Metric.builder().name(name).data(new Metric.Gauge(List.of())).build();
        }
    }

    @Nested
    @DisplayName("LogsData")
    class Logs {

        private final LogsData data = new LogsData(List.of(
                new LogsData.ResourceLogs(
                        Resource.EMPTY,
                        "",
                        List.of(
                                new LogsData.ScopeLogs(
                                        InstrumentationScope.of("s1"), "", List.of(record("a"), record("b"))),
                                new LogsData.ScopeLogs(InstrumentationScope.of("s2"), "", List.of()))),
                new LogsData.ResourceLogs(
                        Resource.EMPTY,
                        "",
                        List.of(new LogsData.ScopeLogs(
                                InstrumentationScope.of("s3"), "", List.of(record("c"), record("d")))))));

        @DisplayName("forEachLogRecord visits every record in flattened order")
        @Test
        void forEachLogRecordVisitsEveryRecordInFlattenedOrder() {
            var visited = new ArrayList<LogRecord>();

            data.forEachLogRecord(visited::add);

            assertThat(visited).containsExactlyElementsOf(data.logRecords());
            assertThat(visited).extracting(LogRecord::eventName).containsExactly("a", "b", "c", "d");
        }

        @DisplayName("logRecordCount equals the flattened record count")
        @Test
        void logRecordCountEqualsFlattenedRecordCount() {
            assertThat(data.logRecordCount()).isEqualTo(4);
        }

        private static LogRecord record(String eventName) {
            return LogRecord.builder().eventName(eventName).build();
        }
    }

    @Nested
    @DisplayName("ProfilesData")
    class Profiles {

        private final ProfilesData data = new ProfilesData(
                List.of(
                        new ProfilesData.ResourceProfiles(
                                Resource.EMPTY,
                                "",
                                List.of(
                                        new ProfilesData.ScopeProfiles(
                                                InstrumentationScope.of("s1"),
                                                "",
                                                List.of(profile("a"), profile("b"))),
                                        new ProfilesData.ScopeProfiles(
                                                InstrumentationScope.of("s2"), "", List.of()))),
                        new ProfilesData.ResourceProfiles(
                                Resource.EMPTY,
                                "",
                                List.of(new ProfilesData.ScopeProfiles(
                                        InstrumentationScope.of("s3"), "", List.of(profile("c")))))));

        @DisplayName("forEachProfile visits every profile in flattened order")
        @Test
        void forEachProfileVisitsEveryProfileInFlattenedOrder() {
            var visited = new ArrayList<Profile>();

            data.forEachProfile(visited::add);

            assertThat(visited).containsExactlyElementsOf(data.profiles());
            assertThat(visited)
                    .extracting(Profile::profileId)
                    .containsExactly("a".repeat(32), "b".repeat(32), "c".repeat(32));
        }

        @DisplayName("profileCount equals the flattened profile count")
        @Test
        void profileCountEqualsFlattenedProfileCount() {
            assertThat(data.profileCount()).isEqualTo(3);
        }

        private static Profile profile(String digit) {
            return Profile.builder().profileId(digit.repeat(32)).build();
        }
    }
}
