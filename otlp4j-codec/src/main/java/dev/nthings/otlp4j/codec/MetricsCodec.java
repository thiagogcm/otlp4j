package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireType.LENGTH_DELIMITED;
import static dev.nthings.otlp4j.codec.WireType.VARINT;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.Metric;
import dev.nthings.otlp4j.model.Metric.AggregationTemporality;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.MetricsData.ResourceMetrics;
import dev.nthings.otlp4j.model.MetricsData.ScopeMetrics;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Function;

final class MetricsCodec implements RequestCodec<MetricsData> {

    private static final Envelope<ResourceMetrics, ScopeMetrics, Metric> ENVELOPE = new Envelope<>(
            new Envelope.Group<>(
                    ResourceMetrics::new,
                    ResourceMetrics::resource,
                    ResourceMetrics::schemaUrl,
                    ResourceMetrics::scopeMetrics),
            new Envelope.Group<>(
                    ScopeMetrics::new, ScopeMetrics::scope, ScopeMetrics::schemaUrl, ScopeMetrics::metrics));

    private static final int NAME = 1 << 3 | LENGTH_DELIMITED;
    private static final int DESCRIPTION = 2 << 3 | LENGTH_DELIMITED;
    private static final int UNIT = 3 << 3 | LENGTH_DELIMITED;
    private static final int GAUGE = 5 << 3 | LENGTH_DELIMITED;
    private static final int SUM = 7 << 3 | LENGTH_DELIMITED;
    private static final int HISTOGRAM = 9 << 3 | LENGTH_DELIMITED;
    private static final int EXPONENTIAL_HISTOGRAM = 10 << 3 | LENGTH_DELIMITED;
    private static final int SUMMARY = 11 << 3 | LENGTH_DELIMITED;
    private static final int METADATA = 12 << 3 | LENGTH_DELIMITED;

    // The kinds of data have their fields in common. Not every kind has all of them.
    private static final int DATA_POINTS = 1 << 3 | LENGTH_DELIMITED;
    private static final int TEMPORALITY = 2 << 3 | VARINT;
    private static final int MONOTONIC = 3 << 3 | VARINT;

    private final SizeEstimate estimate = new SizeEstimate();

    @Override
    public Signal<MetricsData> signal() {
        return Signal.METRICS;
    }

    @Override
    public MessageType type() {
        return OtlpMessages.METRICS;
    }

    @Override
    public MetricsData decode(WireBytes request) {
        return new MetricsData(ENVELOPE.read(new WireReader(request), StringTable.NONE, MetricsCodec::read));
    }

    @Override
    public WireBytes encode(MetricsData batch) {
        return estimate.encode(
                batch.itemCount(),
                out -> ENVELOPE.write(out, batch.resourceMetrics(), StringIndex.NONE, MetricsCodec::write));
    }

    /// The number of data points.
    @Override
    public long itemCount(WireBytes request) {
        return RequestScanner.itemCount(request, MetricsCodec::dataPoints);
    }

    private static long dataPoints(WireReader in) {
        var count = 0L;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                // A metric has data of one kind. When it was sent more, the last one counts.
                case GAUGE, SUM, HISTOGRAM, EXPONENTIAL_HISTOGRAM, SUMMARY -> {
                    count = 0;
                    var metric = in.enter();
                    while (in.find(DATA_POINTS)) {
                        in.skip(DATA_POINTS);
                        count++;
                    }
                    in.leave(metric);
                }
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return count;
    }

    private static Metric read(WireReader in) {
        var name = "";
        var description = "";
        var unit = "";
        Metric.Data data = Metric.noData();
        var metadata = Attributes.builder();
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case NAME -> name = in.string();
                case DESCRIPTION -> description = in.string();
                case UNIT -> unit = in.key();
                case GAUGE -> data = data(in, NumberPointCodec::read, (points, _, _) -> new Metric.Gauge(points));
                case SUM -> data = data(in, NumberPointCodec::read, Metric.Sum::new);
                case HISTOGRAM -> data = data(
                        in, HistogramPointCodec::read,
                        (points, temporality, _) -> new Metric.Histogram(points, temporality));
                case EXPONENTIAL_HISTOGRAM -> data = data(
                        in, ExponentialHistogramPointCodec::read,
                        (points, temporality, _) -> new Metric.ExponentialHistogram(points, temporality));
                case SUMMARY -> data = data(in, SummaryPointCodec::read, (points, _, _) -> new Metric.Summary(points));
                case METADATA -> AttributeReader.attribute(in, metadata);
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return new Metric(name, description, unit, data, metadata.build());
    }

    @FunctionalInterface
    private interface DataFactory<P> {
        Metric.Data create(List<P> points, AggregationTemporality temporality, boolean monotonic);
    }

    private static <P> Metric.Data data(WireReader in, Function<WireReader, P> point, DataFactory<P> factory) {
        var points = new ArrayList<P>();
        var temporality = 0;
        var monotonic = false;
        var outer = in.enter();
        for (var tag = in.tag(); tag != 0; tag = in.tag()) {
            switch (tag) {
                case DATA_POINTS -> points.add(point.apply(in));
                case TEMPORALITY -> temporality = in.varint32();
                case MONOTONIC -> monotonic = in.bool();
                default -> in.skip(tag);
            }
        }
        in.leave(outer);
        return factory.create(points, AggregationTemporality.fromNumber(temporality), monotonic);
    }

    private static void write(WireWriter out, Metric metric) {
        AttributeWriter.attributes(out, METADATA, metric.metadata());
        var before = out.size();
        switch (metric.data()) {
            case Metric.Gauge(var points) -> {
                points(out, points, NumberPointCodec::write);
                out.message(GAUGE, before);
            }
            case Metric.Sum(var points, var temporality, var monotonic) -> {
                out.bool(MONOTONIC, monotonic);
                out.varint(TEMPORALITY, temporality.number());
                points(out, points, NumberPointCodec::write);
                out.message(SUM, before);
            }
            case Metric.Histogram(var points, var temporality) -> {
                out.varint(TEMPORALITY, temporality.number());
                points(out, points, HistogramPointCodec::write);
                out.message(HISTOGRAM, before);
            }
            case Metric.ExponentialHistogram(var points, var temporality) -> {
                out.varint(TEMPORALITY, temporality.number());
                points(out, points, ExponentialHistogramPointCodec::write);
                out.message(EXPONENTIAL_HISTOGRAM, before);
            }
            case Metric.Summary(var points) -> {
                points(out, points, SummaryPointCodec::write);
                out.message(SUMMARY, before);
            }
            case Metric.NoData() -> {}
        }
        out.string(UNIT, metric.unit());
        out.string(DESCRIPTION, metric.description());
        out.string(NAME, metric.name());
    }

    private static <P> void points(WireWriter out, List<P> points, BiConsumer<WireWriter, P> point) {
        for (var i = points.size() - 1; i >= 0; i--) {
            var before = out.size();
            point.accept(out, points.get(i));
            out.message(DATA_POINTS, before);
        }
    }
}
