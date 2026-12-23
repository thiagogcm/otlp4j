package dev.nthings.otlp4j.components.connector;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import dev.nthings.otlp4j.model.Metric.AggregationTemporality;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/// The configuration for a [SpanMetricsConnectorFactory].
///
/// @param interval         how often the metrics are emitted, positive
/// @param temporality      whether a point covers everything since its series started (`CUMULATIVE`) or
///                         only what came after the previous emission (`DELTA`)
/// @param dimensions       the attributes that tell series apart besides the built-in ones. Each is read
///                         from the span and, when the span does not have it, from the resource
/// @param durationBounds   the upper bounds of the duration histogram's buckets, positive and increasing
/// @param maxSeries        the most series kept apart, at least one. Spans that would need another one
///                         are counted together in a single overflow series
/// @param seriesExpiration how long a cumulative series is still emitted after its last span, positive.
///                         A series that expires while its metrics cannot be delivered is kept until
///                         they are
public record SpanMetricsConnectorConfig(
        Duration interval,
        AggregationTemporality temporality,
        List<String> dimensions,
        List<Duration> durationBounds,
        int maxSeries,
        Duration seriesExpiration)
        implements ComponentConfig {

    private static final List<Duration> DEFAULT_DURATION_BOUNDS = List.of(
            Duration.ofNanos(500_000), Duration.ofMillis(1), Duration.ofNanos(2_500_000), Duration.ofMillis(5),
            Duration.ofMillis(10), Duration.ofMillis(25), Duration.ofMillis(50), Duration.ofMillis(100),
            Duration.ofMillis(250), Duration.ofMillis(500), Duration.ofSeconds(1), Duration.ofMillis(2_500),
            Duration.ofSeconds(5), Duration.ofSeconds(10), Duration.ofSeconds(30), Duration.ofSeconds(60));

    /// Validates the components.
    public SpanMetricsConnectorConfig {
        Objects.requireNonNull(interval, "interval");
        Objects.requireNonNull(temporality, "temporality");
        Objects.requireNonNull(seriesExpiration, "seriesExpiration");
        dimensions = dimensions.stream().distinct().toList();
        durationBounds = List.copyOf(durationBounds);
        if (interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("interval must be positive, got " + interval);
        }
        if (temporality == AggregationTemporality.UNSPECIFIED) {
            throw new IllegalArgumentException("temporality must be CUMULATIVE or DELTA");
        }
        for (var dimension : dimensions) {
            if (SeriesKey.BUILT_IN_ATTRIBUTES.contains(dimension)) {
                throw new IllegalArgumentException("every series already has the attribute " + dimension);
            }
        }
        var previous = Duration.ZERO;
        for (var bound : durationBounds) {
            if (bound.compareTo(previous) <= 0) {
                throw new IllegalArgumentException(
                        "durationBounds must be positive and increasing, got " + durationBounds);
            }
            previous = bound;
        }
        if (maxSeries < 1) {
            throw new IllegalArgumentException("maxSeries must be >= 1, got " + maxSeries);
        }
        if (seriesExpiration.isZero() || seriesExpiration.isNegative()) {
            throw new IllegalArgumentException("seriesExpiration must be positive, got " + seriesExpiration);
        }
    }

    /// The default configuration: cumulative metrics every 60 seconds with the built-in attributes only,
    /// 16 duration bounds from 0.5 milliseconds to 60 seconds, at most 10,000 series, and expiration
    /// after an hour without spans.
    ///
    /// @return the default config
    public static SpanMetricsConnectorConfig defaults() {
        return builder().build();
    }

    /// A builder seeded with the [#defaults()].
    ///
    /// @return a fresh builder
    public static Builder builder() {
        return new Builder();
    }

    /// A fluent builder for [SpanMetricsConnectorConfig].
    public static final class Builder {

        private Duration interval = Duration.ofSeconds(60);
        private AggregationTemporality temporality = AggregationTemporality.CUMULATIVE;
        private List<String> dimensions = List.of();
        private List<Duration> durationBounds = DEFAULT_DURATION_BOUNDS;
        private int maxSeries = 10_000;
        private Duration seriesExpiration = Duration.ofHours(1);

        private Builder() {}

        /// Sets how often the metrics are emitted.
        ///
        /// @param interval the emission interval
        /// @return this builder
        public Builder interval(Duration interval) {
            this.interval = interval;
            return this;
        }

        /// Selects cumulative or delta points. Prometheus and the systems built on it expect cumulative
        /// ones.
        ///
        /// @param temporality the temporality of both metrics
        /// @return this builder
        public Builder temporality(AggregationTemporality temporality) {
            this.temporality = temporality;
            return this;
        }

        /// Sets the attributes that tell series apart besides the built-in ones, such as `http.route` or
        /// `deployment.environment.name`. Every distinct combination of values is a series.
        ///
        /// @param dimensions the span or resource attribute keys
        /// @return this builder
        public Builder dimensions(String... dimensions) {
            this.dimensions = List.of(dimensions);
            return this;
        }

        /// Sets the upper bounds of the duration histogram's buckets.
        ///
        /// @param bounds the bounds, positive and increasing
        /// @return this builder
        public Builder durationBounds(Duration... bounds) {
            this.durationBounds = List.of(bounds);
            return this;
        }

        /// Sets the most series kept apart.
        ///
        /// @param maxSeries the series limit
        /// @return this builder
        public Builder maxSeries(int maxSeries) {
            this.maxSeries = maxSeries;
            return this;
        }

        /// Sets how long a cumulative series is still emitted after its last span.
        ///
        /// @param expiration the time without spans after which a series ends
        /// @return this builder
        public Builder seriesExpiration(Duration expiration) {
            this.seriesExpiration = expiration;
            return this;
        }

        /// Builds the config.
        ///
        /// @return the config
        public SpanMetricsConnectorConfig build() {
            return new SpanMetricsConnectorConfig(
                    interval, temporality, dimensions, durationBounds, maxSeries, seriesExpiration);
        }
    }
}
