package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.concurrent.CompletionStage;

/// Creates exporters, the ends of a pipeline.
///
/// @param <C> the typed configuration this factory accepts
public interface ExporterFactory<C extends ComponentConfig> extends ComponentFactory<C> {

    /// Creates one exporter for `signal`.
    ///
    /// @param ctx    the create context
    /// @param config the exporter configuration
    /// @param signal the signal this exporter operates on
    /// @param <T>    the signal's domain batch type
    /// @return the exporter
    <T> Exporter<T> create(CreateContext ctx, C config, SignalDescriptor<T> signal);

    /// Makes an exporter of a function, for any signal.
    ///
    /// @param type     the component type
    /// @param terminal delivers the payloads
    /// @return the factory
    static ExporterFactory<ComponentConfig.None> of(String type, Terminal terminal) {
        return new FunctionExporterFactory(type, terminal);
    }

    /// Delivers the payloads of an [#of] exporter.
    @FunctionalInterface
    interface Terminal {

        /// Consumes one payload.
        ///
        /// @param context    the delivery context
        /// @param data       the payload
        /// @param provenance the exporter and signal to attribute the result to
        /// @return a stage completing with the result
        CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<?> data, Provenance provenance);
    }
}
