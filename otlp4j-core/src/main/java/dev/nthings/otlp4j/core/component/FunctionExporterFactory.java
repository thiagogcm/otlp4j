package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;

/// The factory behind [ExporterFactory#of].
record FunctionExporterFactory(String type, ExporterFactory.Terminal terminal) implements ExporterFactory {

    @Override
    public <T extends SignalData> Exporter<T> create(ComponentContext ctx, Signal<T> signal) {
        return terminal::consume;
    }
}
