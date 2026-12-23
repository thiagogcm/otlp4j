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

/// A dependency-free sample [GatewayMetrics] adapter that keeps every instrument in memory and logs
/// through slf4j. Counters accumulate in an [AtomicLong] and log each delta at TRACE; histograms keep
/// only how many durations they took and their total, which is enough for a mean; gauges hold their live
/// [LongSupplier] until unregistered. Call [#logSnapshot] on a schedule to emit every instrument series'
/// current value at INFO (an operator's periodic health line), or read the same values from
/// [#snapshot].
///
/// This is a reference for writing an adapter. To export the metrics, use the `otlp4j-opentelemetry`
/// module's `OpenTelemetryGatewayMetrics`. Thread-safe: the maps are concurrent and counter state is
/// atomic.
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

    /// The current value of every instrument series, keyed `name{attributes}`: counters with their
    /// accumulated total, registered gauges with a fresh sample, and histograms with a `.count` and a
    /// `.nanos` total.
    ///
    /// @return the series values, sorted by key
    public SortedMap<String, Long> snapshot() {
        var values = new TreeMap<String, Long>();
        counters.forEach((series, total) -> values.put(series.key(), total.get()));
        histograms.forEach((series, durations) -> {
            values.put(series.key(".count"), durations.count().get());
            values.put(series.key(".nanos"), durations.totalNanos().get());
        });
        gauges.forEach((series, value) -> values.put(series.key(), value.getAsLong()));
        return values;
    }

    /// Logs every instrument series' current value at INFO. Intended to be called periodically by an
    /// operator schedule.
    public void logSnapshot() {
        snapshot().forEach((series, value) -> log.info("otlp4j metric {} = {}", series, value));
    }
}
