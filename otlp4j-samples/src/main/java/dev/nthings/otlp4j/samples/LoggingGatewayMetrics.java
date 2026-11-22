package dev.nthings.otlp4j.samples;

import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// A dependency-free sample [GatewayMetrics] adapter that keeps every instrument in memory and logs
/// through slf4j. Counters accumulate in an [AtomicLong] and log each delta at TRACE; gauges hold
/// their live [LongSupplier] until unregistered. Call [#logSnapshot] on a schedule to emit every
/// instrument's current value at INFO (an operator's periodic health line).
///
/// This is a reference adapter, not the recommended production sink: an OpenTelemetry-SDK adapter
/// (bridging [#counter] onto an OTel `LongCounter` and [#gauge] onto an observable gauge) belongs in
/// a sample module so the OTel dependency stays out of the API module. Thread-safe: the maps are
/// concurrent and counter state is atomic.
public final class LoggingGatewayMetrics implements GatewayMetrics {

    private static final Logger log = LoggerFactory.getLogger(LoggingGatewayMetrics.class);

    private record Series(String name, Map<String, String> attributes) {}

    private final Map<Series, AtomicLong> counters = new ConcurrentHashMap<>();
    private final Map<Series, LongSupplier> gauges = new ConcurrentHashMap<>();

    @Override
    public LongCounter counter(String name, String description, Map<String, String> attributes) {
        var series = new Series(name, Map.copyOf(attributes));
        var total = counters.computeIfAbsent(series, ignored -> new AtomicLong());
        return delta -> {
            var current = total.addAndGet(delta);
            log.trace("otlp4j metric {}{} += {} (now {})", name, series.attributes(), delta, current);
        };
    }

    @Override
    public Registration gauge(
            String name, String description, Map<String, String> attributes, LongSupplier value) {
        var series = new Series(name, Map.copyOf(attributes));
        gauges.put(series, value);
        return () -> gauges.remove(series, value);
    }

    /// The accumulated value of counter `name`, summed over all its series; `0` if never incremented.
    ///
    /// @param name the `otlp4j.*` counter name
    /// @return the accumulated count
    public long counterValue(String name) {
        return counters.entrySet().stream()
                .filter(entry -> entry.getKey().name().equals(name))
                .mapToLong(entry -> entry.getValue().get())
                .sum();
    }

    /// The accumulated value of the series of counter `name` with exactly `attributes`.
    ///
    /// @param name       the `otlp4j.*` counter name
    /// @param attributes the series' attributes
    /// @return the accumulated count, `0` if never incremented
    public long counterValue(String name, Map<String, String> attributes) {
        var total = counters.get(new Series(name, Map.copyOf(attributes)));
        return total == null ? 0L : total.get();
    }

    /// The sampled value of gauge `name`, summed over all its registered series; `0` if none is
    /// registered.
    ///
    /// @param name the `otlp4j.*` gauge name
    /// @return the sampled value
    public long gaugeValue(String name) {
        return gauges.entrySet().stream()
                .filter(entry -> entry.getKey().name().equals(name))
                .mapToLong(entry -> entry.getValue().getAsLong())
                .sum();
    }

    /// The sampled value of the series of gauge `name` with exactly `attributes`.
    ///
    /// @param name       the `otlp4j.*` gauge name
    /// @param attributes the series' attributes
    /// @return the sampled value, `0` if no such series is registered
    public long gaugeValue(String name, Map<String, String> attributes) {
        var supplier = gauges.get(new Series(name, Map.copyOf(attributes)));
        return supplier == null ? 0L : supplier.getAsLong();
    }

    /// Logs every counter's accumulated value and every registered gauge's sampled value at INFO.
    /// Intended to be called periodically by an operator schedule.
    public void logSnapshot() {
        counters.forEach((series, total) ->
                log.info("otlp4j metric {}{} = {}", series.name(), series.attributes(), total.get()));
        gauges.forEach((series, value) ->
                log.info("otlp4j metric {}{} = {}", series.name(), series.attributes(), value.getAsLong()));
    }
}
