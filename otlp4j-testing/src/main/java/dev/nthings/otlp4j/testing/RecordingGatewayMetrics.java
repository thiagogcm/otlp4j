package dev.nthings.otlp4j.testing;

import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/// An in-memory recording [GatewayMetrics] for tests: counters accumulate in an [AtomicLong], histograms
/// keep every duration, and gauges hold their live [LongSupplier] until unregistered, so a test can
/// assert an instrument's value after driving the component that writes it. No logging, so the testing
/// module carries no logging dependency. Thread-safe: every collection is concurrent and counter state
/// is atomic.
public final class RecordingGatewayMetrics implements GatewayMetrics {

    private record Series(String name, Map<String, String> attributes) {}

    private final Map<Series, AtomicLong> counters = new ConcurrentHashMap<>();
    private final Map<Series, List<Long>> durations = new ConcurrentHashMap<>();
    private final Map<Series, LongSupplier> gauges = new ConcurrentHashMap<>();

    @Override
    public LongCounter counter(String name, String unit, String description, Map<String, String> attributes) {
        var series = new Series(name, Map.copyOf(attributes));
        var total = counters.computeIfAbsent(series, ignored -> new AtomicLong());
        return total::addAndGet;
    }

    @Override
    public DurationHistogram durationHistogram(String name, String description, Map<String, String> attributes) {
        return durations.computeIfAbsent(
                new Series(name, Map.copyOf(attributes)), ignored -> new CopyOnWriteArrayList<>())::add;
    }

    @Override
    public Registration gauge(
            String name, String unit, String description, Map<String, String> attributes, LongSupplier value) {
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

    /// The durations recorded in the series of histogram `name` with exactly `attributes`.
    ///
    /// @param name       the `otlp4j.*` histogram name
    /// @param attributes the series' attributes
    /// @return the durations in nanoseconds, in the order recorded
    public List<Long> durations(String name, Map<String, String> attributes) {
        return List.copyOf(durations.getOrDefault(new Series(name, Map.copyOf(attributes)), List.of()));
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
}
