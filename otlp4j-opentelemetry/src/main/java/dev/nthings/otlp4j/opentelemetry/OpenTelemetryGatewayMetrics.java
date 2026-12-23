package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.MeterProvider;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/// Reports what gateway components measure about themselves as OpenTelemetry metrics, in the [#SCOPE]
/// instrumentation scope. Durations become histograms in seconds.
///
/// It borrows the meter provider, which the application closes after the gateway. Gateways that share one need
/// distinct component ids, or their series coincide.
public final class OpenTelemetryGatewayMetrics implements GatewayMetrics {

    /// The instrumentation scope of every gateway metric.
    public static final String SCOPE = "dev.nthings.otlp4j";

    // OpenTelemetry's boundaries for HTTP and RPC durations span 5 ms to 10 s. Queueing a request takes far less,
    // and an export with retries can take longer.
    private static final List<Double> DURATION_BUCKETS_SECONDS = List.of(
            0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0);

    private static final double NANOS_PER_SECOND = TimeUnit.SECONDS.toNanos(1);

    private final Meter meter;

    private OpenTelemetryGatewayMetrics(Meter meter) {
        this.meter = meter;
    }

    public static OpenTelemetryGatewayMetrics create(MeterProvider meterProvider) {
        return new OpenTelemetryGatewayMetrics(
                Objects.requireNonNull(meterProvider, "meterProvider").get(SCOPE));
    }

    @Override
    public LongCounter counter(String name, String unit, String description, Map<String, String> attributes) {
        var counter = meter.counterBuilder(name).setUnit(unit).setDescription(description).build();
        var series = attributes(attributes);
        return delta -> counter.add(delta, series);
    }

    @Override
    public DurationHistogram durationHistogram(String name, String description, Map<String, String> attributes) {
        var histogram = meter.histogramBuilder(name)
                .setUnit("s")
                .setDescription(description)
                .setExplicitBucketBoundariesAdvice(DURATION_BUCKETS_SECONDS)
                .build();
        var series = attributes(attributes);
        return nanos -> histogram.record(nanos / NANOS_PER_SECOND, series);
    }

    @Override
    public Registration gauge(
            String name, String unit, String description, Map<String, String> attributes, LongSupplier value) {
        var series = attributes(attributes);
        var gauge = meter.gaugeBuilder(name)
                .ofLongs()
                .setUnit(unit)
                .setDescription(description)
                .buildWithCallback(measurement -> measurement.record(value.getAsLong(), series));
        return gauge::close;
    }

    private static Attributes attributes(Map<String, String> attributes) {
        var builder = Attributes.builder();
        attributes.forEach(builder::put);
        return builder.build();
    }
}
