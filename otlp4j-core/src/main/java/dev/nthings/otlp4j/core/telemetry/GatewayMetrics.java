package dev.nthings.otlp4j.core.telemetry;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Map;
import java.util.function.LongSupplier;

/// Self-observability SPI: gateway components report their own health so an operator can see queue
/// depth, drops, drain failures, admission rejections, and export success/failure. The [#noop]
/// default costs nothing; a recording adapter (the samples module ships a slf4j `LoggingGatewayMetrics`)
/// or an OpenTelemetry-SDK adapter turns the instruments into real metrics. Reaches components through
/// the component context a factory receives at creation, and through the transport entry-point builders
/// (`OtlpReceiver.Builder`/`OtlpExporter.Builder` `.telemetry(...)`); defaults to [#noop].
///
/// Instrument names are namespaced `otlp4j.*` and stable across releases. An instrument is identified
/// by its name together with its attributes: every bundled component reports under [#COMPONENT], and
/// an instrument that covers one signal also under [#SIGNAL], so two exporters, or two signals of one
/// exporter, report separate series of the same instrument. Implementations must be thread-safe:
/// counters are incremented from receiver, exporter, and drain threads concurrently.
public interface GatewayMetrics {

    /// The attribute naming the reporting component, in the `type[/name]` form of its id.
    String COMPONENT = "otlp4j.component";

    /// The attribute naming the signal an instrument covers.
    String SIGNAL = "otlp4j.signal";

    /// A monotone counter for `name` with `attributes`; components add deltas as events occur.
    ///
    /// @param name        the `otlp4j.*` instrument name
    /// @param description a one-line human description
    /// @param attributes  the series' attributes
    /// @return the counter handle (a no-op handle under [#noop])
    LongCounter counter(String name, String description, Map<String, String> attributes);

    /// Registers a gauge sampled from `value` at collection time; the returned handle unregisters it
    /// when the component shuts down (so a dead component is not polled forever, preserving the
    /// JVM-isolation posture).
    ///
    /// @param name        the `otlp4j.*` instrument name
    /// @param description a one-line human description
    /// @param attributes  the series' attributes
    /// @param value       the live value, polled by the backend
    /// @return a registration to close on component shutdown
    Registration gauge(String name, String description, Map<String, String> attributes, LongSupplier value);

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

    /// A handle that unregisters a previously registered gauge.
    interface Registration extends AutoCloseable {
        /// Unregisters the gauge; idempotent.
        @Override
        void close();
    }
}
