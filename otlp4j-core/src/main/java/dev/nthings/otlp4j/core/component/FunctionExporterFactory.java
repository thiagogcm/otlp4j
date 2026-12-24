package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Objects;

/// The factory behind [ExporterFactory#of].
record FunctionExporterFactory(String type, ExporterFactory.Terminal terminal) implements ExporterFactory {

    FunctionExporterFactory {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(terminal, "terminal");
    }

    @Override
    public <T extends SignalData> Exporter<T> create(ComponentContext ctx, Signal<T> signal) {
        return terminal::consume;
    }
}
