package dev.nthings.otlp4j.samples;

import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Keeps the metrics of a gateway in memory and logs them on request: an example of a [GatewayMetrics] of your own.
///
/// To export the metrics, use `OpenTelemetryGatewayMetrics` of `otlp4j-opentelemetry` instead.
public final class LoggingGatewayMetrics implements GatewayMetrics {

    private static final Logger log = LoggerFactory.getLogger(LoggingGatewayMetrics.class);

    private record Series(String name, Map<String, String> attributes) {
        String key() {
            return key("");
        }

        String key(String suffix) {
            return name + suffix + new TreeMap<>(attributes);
        }
    }

    private record Durations(AtomicLong count, AtomicLong totalNanos) {}

    private final Map<Series, AtomicLong> counters = new ConcurrentHashMap<>();
    private final Map<Series, Durations> histograms = new ConcurrentHashMap<>();
    private final Map<Series, LongSupplier> gauges = new ConcurrentHashMap<>();

    @Override
    public LongCounter counter(String name, String unit, String description, Map<String, String> attributes) {
        var series = new Series(name, Map.copyOf(attributes));
        var total = counters.computeIfAbsent(series, ignored -> new AtomicLong());
        return delta -> {
            var current = total.addAndGet(delta);
            log.trace("otlp4j metric {}{} += {} (now {})", name, series.attributes(), delta, current);
        };
    }

    @Override
    public DurationHistogram durationHistogram(String name, String description, Map<String, String> attributes) {
        var durations = histograms.computeIfAbsent(
                new Series(name, Map.copyOf(attributes)), ignored -> new Durations(new AtomicLong(), new AtomicLong()));
        return nanos -> {
            durations.count().incrementAndGet();
            durations.totalNanos().addAndGet(nanos);
        };
    }

    @Override
    public Registration gauge(
            String name, String unit, String description, Map<String, String> attributes, LongSupplier value) {
        var series = new Series(name, Map.copyOf(attributes));
        gauges.put(series, value);
        return () -> gauges.remove(series, value);
    }

    /// The current value of every series, under its name and attributes. A histogram has two: `.count`, and the
    /// total in `.nanos`.
    private SortedMap<String, Long> snapshot() {
        var values = new TreeMap<String, Long>();
        counters.forEach((series, total) -> values.put(series.key(), total.get()));
        histograms.forEach((series, durations) -> {
            values.put(series.key(".count"), durations.count().get());
            values.put(series.key(".nanos"), durations.totalNanos().get());
        });
        gauges.forEach((series, value) -> values.put(series.key(), value.getAsLong()));
        return values;
    }

    /// Logs the current value of every series. Call it on a schedule.
    public void logSnapshot() {
        snapshot().forEach((series, value) -> log.info("otlp4j metric {} = {}", series, value));
    }
}
