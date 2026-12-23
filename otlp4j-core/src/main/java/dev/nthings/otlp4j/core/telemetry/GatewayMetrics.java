package dev.nthings.otlp4j.core.telemetry;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Map;
import java.util.function.LongSupplier;

/// Where the components of a gateway report what they receive, export, hold, and lose. Reporting is off with
/// [#noop]. The `otlp4j-opentelemetry` module has the implementation for OpenTelemetry.
///
/// Instrument names begin with `otlp4j.`. A name and its attributes identify an instrument together, so two
/// exporters, or two signals of one exporter, report separate series. Units follow the Unified Code for Units of
/// Measure, as in OpenTelemetry: `By` for bytes, and an annotation such as `{item}` for a count. Several threads use
/// an implementation at once.
public interface GatewayMetrics {

    /// The attribute naming the reporting component, in the `type[/name]` form of its id.
    String COMPONENT = "otlp4j.component";

    /// The attribute naming the signal an instrument covers.
    String SIGNAL = "otlp4j.signal";

    /// The attribute naming how a delivery ended: `accepted`, `retryable` when it was rejected and the
    /// sender may send it again, or `permanent` when it was rejected and sending it again cannot help.
    String OUTCOME = "otlp4j.outcome";

    /// Creates a counter that only rises.
    LongCounter counter(String name, String unit, String description, Map<String, String> attributes);

    /// Creates a histogram of how long operations took. The implementation chooses the buckets and the unit it
    /// reports.
    DurationHistogram durationHistogram(String name, String description, Map<String, String> attributes);

    /// Registers a gauge that reads `value` when the metrics are collected, until the registration is closed.
    Registration gauge(
            String name, String unit, String description, Map<String, String> attributes, LongSupplier value);

    /// The attributes of an instrument that covers all signals of a component.
    static Map<String, String> attributes(ComponentId component) {
        return Map.of(COMPONENT, component.toString());
    }

    /// The attributes of an instrument that covers one signal of a component.
    static Map<String, String> attributes(ComponentId component, SignalDescriptor<?> signal) {
        return Map.of(COMPONENT, component.toString(), SIGNAL, signal.signalName());
    }

    /// Reports nothing.
    static GatewayMetrics noop() {
        return NoopGatewayMetrics.INSTANCE;
    }

    /// A counter that only rises.
    interface LongCounter {

        /// Adds `delta`, which is not negative.
        void add(long delta);
    }

    /// A histogram of durations.
    interface DurationHistogram {

        /// Records a duration, as [System#nanoTime] measures it.
        void record(long nanos);
    }

    /// Unregisters a gauge when closed. Closing it again has no effect.
    interface Registration extends AutoCloseable {

        @Override
        void close();
    }
}
