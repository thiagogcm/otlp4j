package dev.nthings.otlp4j.components.connector;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.TracesData;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/// Sorts spans into series.
final class SpanAggregation {

    private static final List<String> SERVICE = List.of(SeriesKey.SERVICE_NAMESPACE, SeriesKey.SERVICE_NAME);

    private final List<String> dimensions;
    private final long[] boundsNanos;

    SpanAggregation(SpanMetricsConnectorConfig config) {
        this.dimensions = config.dimensions();
        this.boundsNanos = config.durationBounds().stream().mapToLong(Duration::toNanos).toArray();
    }

    /// The durations of the spans in `traces`, by series.
    Map<SeriesKey, Durations> of(TracesData traces) {
        var durations = new HashMap<SeriesKey, Durations>();
        for (var group : traces.resourceSpans()) {
            var resource = group.resource().attributes();
            var service = select(SERVICE, resource, Attributes.empty());
            for (var scope : group.scopeSpans()) {
                for (var span : scope.spans()) {
                    var key = new SeriesKey.Operation(service, span.name(), span.kind(), span.status().code(),
                            select(dimensions, span.attributes(), resource));
                    // A clock that was set back during the span can put its end before its start.
                    var nanos = Math.max(0, span.endEpochNanos() - span.startEpochNanos());
                    durations.computeIfAbsent(key, _ -> new Durations(boundsNanos)).record(nanos);
                }
            }
        }
        return durations;
    }

    /// The attributes named `keys`, each from `first` or else from `second`.
    private static Attributes select(List<String> keys, Attributes first, Attributes second) {
        if (keys.isEmpty()) {
            return Attributes.empty();
        }
        var selected = Attributes.builder();
        for (var key : keys) {
            var value = first.contains(key) ? first.get(key) : second.get(key);
            if (value != null) {
                selected.put(key, value);
            }
        }
        return selected.build();
    }
}
