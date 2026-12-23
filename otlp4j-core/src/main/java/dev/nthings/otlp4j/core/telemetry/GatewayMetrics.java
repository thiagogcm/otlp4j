package dev.nthings.otlp4j.core.telemetry;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Map;
import java.util.function.LongSupplier;

/// Self-observability SPI: gateway components report their own health so an operator can see the items
/// received and exported, how long each step took, queue depth, losses, and admission rejections. The
/// [#noop] default costs nothing. The `otlp4j-opentelemetry` module's `OpenTelemetryGatewayMetrics`
/// turns the instruments into OpenTelemetry metrics, and the samples module's `LoggingGatewayMetrics`
/// shows how to write another adapter. Reaches components through the component context a factory
/// receives at creation, and through the transport entry-point builders
/// (`OtlpReceiver.Builder`/`OtlpExporter.Builder` `.telemetry(...)`); defaults to [#noop].
///
/// Instrument names are namespaced `otlp4j.*`. An instrument is identified by its name together with
/// its attributes: every bundled component reports under [#COMPONENT], an instrument that covers one
/// signal also under [#SIGNAL], and one that tells deliveries apart by their result under [#OUTCOME],
/// so two exporters, or two signals of one exporter, report separate series of the same instrument.
/// Units follow the Unified Code for Units of Measure, as OpenTelemetry's do: `By` for bytes, and an
/// annotation such as `{item}` for a count. Implementations must be thread-safe: receiver, exporter, and
/// drain threads report concurrently.
public interface GatewayMetrics {

    /// The attribute naming the reporting component, in the `type[/name]` form of its id.
    String COMPONENT = "otlp4j.component";

    /// The attribute naming the signal an instrument covers.
    String SIGNAL = "otlp4j.signal";

    /// The attribute naming how a delivery ended: `accepted`, `retryable` when it was rejected and the
    /// sender may send it again, or `permanent` when it was rejected and sending it again cannot help.
    String OUTCOME = "otlp4j.outcome";

    /// A monotone counter for `name` with `attributes`; components add deltas as events occur.
    ///
    /// @param name        the `otlp4j.*` instrument name
    /// @param unit        the unit of what is counted
    /// @param description a one-line human description
    /// @param attributes  the series' attributes
    /// @return the counter handle (a no-op handle under [#noop])
    LongCounter counter(String name, String unit, String description, Map<String, String> attributes);

    /// A histogram of how long operations took. It takes nanoseconds, the resolution of
    /// [System#nanoTime]; the backend chooses the unit it reports and the buckets.
    ///
    /// @param name        the `otlp4j.*` instrument name
    /// @param description a one-line human description
    /// @param attributes  the series' attributes
    /// @return the histogram handle (a no-op handle under [#noop])
    DurationHistogram durationHistogram(String name, String description, Map<String, String> attributes);

    /// Registers a gauge sampled from `value` at collection time; the returned handle unregisters it
    /// when the component shuts down (so a dead component is not polled forever, preserving the
    /// JVM-isolation posture).
    ///
    /// @param name        the `otlp4j.*` instrument name
    /// @param unit        the unit of the value
    /// @param description a one-line human description
    /// @param attributes  the series' attributes
    /// @param value       the live value, polled by the backend
    /// @return a registration to close on component shutdown
    Registration gauge(
            String name, String unit, String description, Map<String, String> attributes, LongSupplier value);

    /// The attributes of an instrument a component reports for all its signals.
    ///
    /// @param component the reporting component
    /// @return the [#COMPONENT] attribute
    static Map<String, String> attributes(ComponentId component) {
        return Map.of(COMPONENT, component.toString());
    }

    /// The attributes of an instrument a component reports for one signal.
    ///
    /// @param component the reporting component
    /// @param signal    the signal the instrument covers
    /// @return the [#COMPONENT] and [#SIGNAL] attributes
    static Map<String, String> attributes(ComponentId component, SignalDescriptor<?> signal) {
        return Map.of(COMPONENT, component.toString(), SIGNAL, signal.signalName());
    }

    /// The shared no-op registry: every instrument does nothing.
    ///
    /// @return the no-op instance
    static GatewayMetrics noop() {
        return NoopGatewayMetrics.INSTANCE;
    }

    /// A monotone counter instrument.
    interface LongCounter {
        /// Adds `delta` (must be greater than or equal to 0).
        ///
        /// @param delta the non-negative increment
        void add(long delta);
    }

    /// A histogram of durations.
    interface DurationHistogram {
        /// Records one duration (must be greater than or equal to 0).
        ///
        /// @param nanos the duration in nanoseconds
        void record(long nanos);
    }

    /// A handle that unregisters a previously registered gauge.
    interface Registration extends AutoCloseable {
        /// Unregisters the gauge; idempotent.
        @Override
        void close();
    }
}
