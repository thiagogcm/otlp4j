package dev.nthings.otlp4j.components.connector;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;

import dev.nthings.otlp4j.core.component.Connector;
import dev.nthings.otlp4j.core.component.ConnectorFactory;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.signal.SignalPair;
import dev.nthings.otlp4j.model.MetricsData;
import java.util.Set;

/// The factory for the built-in span metrics connector, type `span_metrics`. It turns spans into the rate,
/// errors, and duration of every operation of every service:
///
///   - `traces.span.metrics.calls`, a monotonic sum, counts the spans;
///   - `traces.span.metrics.duration`, a histogram in seconds, records how long they took.
///
/// Both have a series for each service, span name, span kind, and span status, and for each combination
/// of the configured dimensions. The errors are the series whose `status.code` is `STATUS_CODE_ERROR`.
///
/// The connector aggregates in memory and emits every [SpanMetricsConnectorConfig#interval], so spans are
/// acknowledged before their metrics are delivered.
public final class SpanMetricsConnectorFactory implements ConnectorFactory<SpanMetricsConnectorConfig> {

    /// The component type name.
    public static final String TYPE = "span_metrics";

    private static final Set<SignalPair<?, ?>> PAIRS = Set.of(new SignalPair<>(TRACES, METRICS));

    /// Creates a span metrics connector factory.
    public SpanMetricsConnectorFactory() {
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public SpanMetricsConnectorConfig defaultConfig() {
        return SpanMetricsConnectorConfig.defaults();
    }

    @Override
    public Set<SignalPair<?, ?>> supportedPairs() {
        return PAIRS;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <I, O> Connector<I> create(
            CreateContext ctx, SpanMetricsConnectorConfig config, SignalPair<I, O> pair, SignalConsumer<O> next) {
        if (!PAIRS.contains(pair)) {
            throw new IllegalArgumentException("unsupported connector pair: " + pair);
        }
        // The one supported pair fixes I to TracesData and O to MetricsData.
        return (Connector<I>) new SpanMetricsConnector(ctx, config, (SignalConsumer<MetricsData>) next);
    }
}
