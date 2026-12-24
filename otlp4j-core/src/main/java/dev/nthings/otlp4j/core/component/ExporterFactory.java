package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.consumer.BatchHandler;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Objects;

/// Creates exporters, the ends of a pipeline.
public interface ExporterFactory extends ComponentFactory {

    /// Whether its exporters take `signal`. A gateway that needs a signal the factory does not support does not
    /// build.
    default boolean supports(Signal<?> signal) {
        return true;
    }

    /// Creates the exporter of one signal.
    <T extends SignalData> Exporter<T> create(ComponentContext ctx, Signal<T> signal);

    /// This factory, with exporters that finish each payload when its sender gives up. The sender still leaves at once.
    /// It is for an exporter that uses what an interruption closes, such as a `FileChannel` that requests share or the
    /// connections of a database pool. An exporter behind a queue does not need it.
    ///
    /// A flush and a shutdown wait for those payloads.
    default ExporterFactory uninterrupted() {
        return new UninterruptedExporterFactory(this);
    }

    /// Makes an exporter of a function that takes the batches of any signal. A batch is accepted when the function
    /// returns, and rejected retryably when it throws.
    static ExporterFactory of(String type, BatchHandler<SignalData> handler) {
        Objects.requireNonNull(handler, "handler");
        return ofConsumer(type, (_, payload) -> {
            handler.handle(payload.data());
            return DeliveryResult.accepted();
        });
    }

    /// Makes an exporter of a function that needs the client's headers or decides on the result.
    static ExporterFactory ofConsumer(String type, Terminal terminal) {
        return new FunctionExporterFactory(type, terminal);
    }

    /// Delivers the payloads of an exporter made with [#ofConsumer].
    @FunctionalInterface
    interface Terminal {

        /// Takes one payload, as [dev.nthings.otlp4j.core.consumer.SignalConsumer#consume] does.
        ///
        /// @throws Exception when the payload was not delivered; it is then rejected retryably
        DeliveryResult consume(ConsumeContext context, Payload<?> payload) throws Exception;
    }
}
