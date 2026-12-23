package dev.nthings.otlp4j.model;

import java.util.List;
import java.util.Objects;

/// A named metric and its time series. One that arrived without any data has [NoData].
public record Metric(String name, String description, String unit, Data data, Attributes metadata) {

    public Metric {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(description, "description");
        Objects.requireNonNull(unit, "unit");
        Objects.requireNonNull(data, "data (use Metric.noData() for none)");
        Objects.requireNonNull(metadata, "metadata");
    }

    public static Builder builder() {
        return new Builder();
    }

    /// Returns a pre-populated [Builder] for copy-modify transforms.
    public Builder toBuilder() {
        return new Builder()
                .name(name)
                .description(description)
                .unit(unit)
                .data(data)
                .metadata(metadata);
    }

    /// A [Gauge] payload over the given points. For a `List`, use `new Gauge(points)`.
    public static Gauge gauge(NumberPoint... points) {
        return new Gauge(List.of(points));
    }

    /// A [Sum] payload with the given temporality and monotonicity.
    public static Sum sum(AggregationTemporality temporality, boolean monotonic, NumberPoint... points) {
        return new Sum(List.of(points), temporality, monotonic);
    }

    /// A [Histogram] payload with the given temporality.
    public static Histogram histogram(AggregationTemporality temporality, HistogramPoint... points) {
        return new Histogram(List.of(points), temporality);
    }

    /// An [ExponentialHistogram] payload with the given temporality.
    public static ExponentialHistogram exponentialHistogram(
            AggregationTemporality temporality, ExponentialHistogramPoint... points) {
        return new ExponentialHistogram(List.of(points), temporality);
    }

    /// A [Summary] payload over the given points. For a `List`, use `new Summary(points)`.
    public static Summary summary(SummaryPoint... points) {
        return new Summary(List.of(points));
    }

    /// The data of a metric that has none.
    public static NoData noData() {
        return NoData.INSTANCE;
    }

    /// The aggregation kind of a metric and its data points.
    public sealed interface Data
            permits Gauge, Sum, Histogram, ExponentialHistogram, Summary, NoData {

        /// The data points, whose type depends on the kind.
        List<?> points();
    }

    public record Gauge(List<NumberPoint> points) implements Data {
        public Gauge {
            points = List.copyOf(points);
        }
    }

    public record Sum(List<NumberPoint> points, AggregationTemporality temporality, boolean monotonic)
            implements Data {
        public Sum {
            Objects.requireNonNull(temporality, "temporality");
            points = List.copyOf(points);
        }
    }

    public record Histogram(List<HistogramPoint> points, AggregationTemporality temporality)
            implements Data {
        public Histogram {
            Objects.requireNonNull(temporality, "temporality");
            points = List.copyOf(points);
        }
    }

    public record ExponentialHistogram(
            List<ExponentialHistogramPoint> points, AggregationTemporality temporality)
            implements Data {
        public ExponentialHistogram {
            Objects.requireNonNull(temporality, "temporality");
            points = List.copyOf(points);
        }
    }

    public record Summary(List<SummaryPoint> points) implements Data {
        public Summary {
            points = List.copyOf(points);
        }
    }

    /// The data of a metric that has none, which OTLP allows.
    public record NoData() implements Data {
        private static final NoData INSTANCE = new NoData();

        @Override
        public List<?> points() {
            return List.of();
        }
    }

    /// How a metric aggregator reports values relative to time.
    public enum AggregationTemporality {
        UNSPECIFIED(0),
        DELTA(1),
        CUMULATIVE(2);

        private final int number;

        AggregationTemporality(int number) {
            this.number = number;
        }

        /// The numeric aggregation temporality as defined by the protocol.
        public int number() {
            return number;
        }

        // Cached to avoid values()'s per-call array clone on the decode hot path.
        private static final AggregationTemporality[] VALUES = values();

        /// Resolves a temporality from its protocol number, falling back to [#UNSPECIFIED].
        public static AggregationTemporality fromNumber(int number) {
            for (var value : VALUES) {
                if (value.number == number) {
                    return value;
                }
            }
            return UNSPECIFIED;
        }
    }

    /// Fluent builder for [Metric]. Fields default to empty, and `data` to [NoData].
    public static final class Builder {

        private String name = "";
        private String description = "";
        private String unit = "";
        private Data data = NoData.INSTANCE;
        private Attributes metadata = Attributes.empty();

        private Builder() {}

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder unit(String unit) {
            this.unit = unit;
            return this;
        }

        public Builder data(Data data) {
            this.data = Objects.requireNonNull(data, "data (use Metric.noData() for none)");
            return this;
        }

        public Builder metadata(Attributes metadata) {
            this.metadata = metadata;
            return this;
        }

        public Metric build() {
            return new Metric(name, description, unit, data, metadata);
        }
    }
}
