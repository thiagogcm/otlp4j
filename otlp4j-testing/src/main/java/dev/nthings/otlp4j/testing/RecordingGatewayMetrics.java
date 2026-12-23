package dev.nthings.otlp4j.testing;

import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/// A [GatewayMetrics] that keeps in memory what the components report, for tests to read.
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

    /// The sum of every series of the counter.
    public long counterValue(String name) {
        return counters.entrySet().stream()
                .filter(entry -> entry.getKey().name().equals(name))
                .mapToLong(entry -> entry.getValue().get())
                .sum();
    }

    /// The series with exactly `attributes`, or 0.
    public long counterValue(String name, Map<String, String> attributes) {
        var total = counters.get(new Series(name, Map.copyOf(attributes)));
        return total == null ? 0L : total.get();
    }

    /// The recorded nanoseconds of the series with exactly `attributes`, in order.
    public List<Long> durations(String name, Map<String, String> attributes) {
        return List.copyOf(durations.getOrDefault(new Series(name, Map.copyOf(attributes)), List.of()));
    }

    /// The sum of every series registered for the gauge.
    public long gaugeValue(String name) {
        return gauges.entrySet().stream()
                .filter(entry -> entry.getKey().name().equals(name))
                .mapToLong(entry -> entry.getValue().getAsLong())
                .sum();
    }

    /// The series with exactly `attributes`, or 0.
    public long gaugeValue(String name, Map<String, String> attributes) {
        var supplier = gauges.get(new Series(name, Map.copyOf(attributes)));
        return supplier == null ? 0L : supplier.getAsLong();
    }
}
