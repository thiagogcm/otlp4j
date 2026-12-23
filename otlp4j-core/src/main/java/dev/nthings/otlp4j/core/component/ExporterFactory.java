package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.concurrent.CompletionStage;

/// Creates exporters, the ends of a pipeline.
///
/// @param <C> the configuration type
public interface ExporterFactory<C extends ComponentConfig> extends ComponentFactory<C> {

    /// Creates the exporter of one signal.
    <T> Exporter<T> create(CreateContext ctx, C config, SignalDescriptor<T> signal);

    /// Makes an exporter of a function, for any signal.
    ///
    /// @param terminal delivers the payloads
    static ExporterFactory<ComponentConfig.None> of(String type, Terminal terminal) {
        return new FunctionExporterFactory(type, terminal);
    }

    /// Delivers the payloads of an [#of] exporter.
    @FunctionalInterface
    interface Terminal {

        /// Consumes one payload.
        ///
        /// @param provenance the exporter and signal to attribute the result to
        /// @return a stage completing with the result
        CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<?> data, Provenance provenance);
    }
}
