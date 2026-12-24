package dev.nthings.otlp4j.core.pipeline;

import dev.nthings.otlp4j.core.signal.Signal;
import java.util.Objects;

/// A pipeline's id, in the `signal[/name]` form of the OpenTelemetry Collector: `traces`, or
/// `traces/high-priority` for another traces pipeline.
///
/// @param name the name, or the empty string
public record PipelineId(Signal<?> signal, String name) {

    /// Rejects nulls.
    public PipelineId {
        Objects.requireNonNull(signal, "signal");
        Objects.requireNonNull(name, "name");
    }

    /// The unnamed pipeline of a signal.
    public static PipelineId of(Signal<?> signal) {
        return new PipelineId(signal, "");
    }

    /// The `signal[/name]` form.
    @Override
    public String toString() {
        return name.isEmpty() ? signal.name() : signal.name() + "/" + name;
    }
}
