package dev.nthings.otlp4j.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.model.TracesData.ResourceSpans;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Model snapshot immutability")
class ModelImmutabilityTest {

    @DisplayName("TracesData defensively copies its ResourceSpans list")
    @Test
    void traceDataDefensivelyCopiesItsResourceSpansList() {
        var source = new ArrayList<ResourceSpans>();
        var trace = new TracesData(source);

        source.add(new ResourceSpans(Resource.EMPTY, "", List.of()));

        assertThat(trace.resourceSpans()).isEmpty();
        assertThatThrownBy(() -> trace.resourceSpans().add(null))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @DisplayName("Span defensively copies its events and links lists")
    @Test
    void spanDefensivelyCopiesItsEventsAndLinksLists() {
        var events = new ArrayList<Span.Event>();
        var links = new ArrayList<Span.Link>();
        var span = Span.builder().name("op").events(events).links(links).build();

        events.add(new Span.Event(1L, "late", Attributes.empty(), 0));
        links.add(new Span.Link(
                TraceId.of("0102030405060708090a0b0c0d0e0f10"), SpanId.of("0102030405060708"), "", Attributes.empty(), 0, 0));

        assertThat(span.events()).isEmpty();
        assertThat(span.links()).isEmpty();
        assertThatThrownBy(() -> span.events().add(null))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> span.links().add(null))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @DisplayName("Metric data kinds defensively copy their point lists")
    @Test
    void metricPointBearingDataKindsDefensivelyCopyTheirPointLists() {
        var numberPoints = new ArrayList<NumberPoint>();
        var gauge = new Metric.Gauge(numberPoints);
        var sum = new Metric.Sum(numberPoints, Metric.AggregationTemporality.DELTA, true);
        numberPoints.add(NumberPoint.of(Attributes.empty(), 0, 1L));

        assertThat(gauge.points()).isEmpty();
        assertThat(sum.points()).isEmpty();
        assertThatThrownBy(() -> gauge.points().add(null))
                .isInstanceOf(UnsupportedOperationException.class);

        var histogramPoints = new ArrayList<HistogramPoint>();
        var histogram = new Metric.Histogram(histogramPoints, Metric.AggregationTemporality.CUMULATIVE);
        histogramPoints.add(histogramPoint());
        assertThat(histogram.points()).isEmpty();

        var expPoints = new ArrayList<ExponentialHistogramPoint>();
        var expHistogram =
                new Metric.ExponentialHistogram(expPoints, Metric.AggregationTemporality.DELTA);
        expPoints.add(exponentialHistogramPoint());
        assertThat(expHistogram.points()).isEmpty();

        var summaryPoints = new ArrayList<SummaryPoint>();
        var summary = new Metric.Summary(summaryPoints);
        summaryPoints.add(new SummaryPoint(Attributes.empty(), 0, 0, 0, 0.0, List.of(), 0));
        assertThat(summary.points()).isEmpty();
    }

    @DisplayName("HistogramPoint defensively copies its bucket and bound lists")
    @Test
    void histogramPointDefensivelyCopiesItsBucketAndBoundLists() {
        var bucketCounts = new ArrayList<Long>(List.of(1L, 2L));
        var explicitBounds = new ArrayList<Double>(List.of(0.5));
        var point = HistogramPoint.builder()
                .count(3)
                .bucketCounts(bucketCounts)
                .explicitBounds(explicitBounds)
                .build();

        bucketCounts.add(99L);
        explicitBounds.add(99.0);

        assertThat(point.bucketCounts()).containsExactly(1L, 2L);
        assertThat(point.explicitBounds()).containsExactly(0.5);
        assertThatThrownBy(() -> point.bucketCounts().add(0L))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @DisplayName("ExponentialHistogramPoint.Buckets defensively copies its counts list")
    @Test
    void exponentialHistogramBucketsDefensivelyCopiesItsCountsList() {
        var counts = new ArrayList<Long>(List.of(1L, 2L, 3L));
        var buckets = new ExponentialHistogramPoint.Buckets(4, counts);

        counts.add(99L);

        assertThat(buckets.bucketCounts()).containsExactly(1L, 2L, 3L);
        assertThatThrownBy(() -> buckets.bucketCounts().add(0L))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @DisplayName("SummaryPoint defensively copies its quantile list")
    @Test
    void summaryPointDefensivelyCopiesItsQuantileList() {
        var quantiles = new ArrayList<SummaryPoint.Quantile>();
        quantiles.add(new SummaryPoint.Quantile(0.5, 1.0));
        var point = new SummaryPoint(Attributes.empty(), 0, 0, 1, 1.0, quantiles, 0);

        quantiles.add(new SummaryPoint.Quantile(0.9, 9.0));

        assertThat(point.quantileValues()).hasSize(1);
        assertThatThrownBy(() -> point.quantileValues().clear())
                .isInstanceOf(UnsupportedOperationException.class);
    }

    private static HistogramPoint histogramPoint() {
        return HistogramPoint.builder()
                .build();
    }

    private static ExponentialHistogramPoint exponentialHistogramPoint() {
        return ExponentialHistogramPoint.builder()
                .build();
    }
}
