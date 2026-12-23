package dev.nthings.otlp4j.core.pipeline;

import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Objects;
import java.util.Optional;

/// A pipeline's id, in the `signal[/name]` form of the OpenTelemetry Collector: `traces`, or
/// `traces/high-priority` for another traces pipeline.
public record PipelineId(SignalDescriptor<?> signal, Optional<String> name) {

    /// Rejects nulls and a blank name.
    public PipelineId {
        Objects.requireNonNull(signal, "signal");
        Objects.requireNonNull(name, "name");
        if (name.isPresent() && name.get().isBlank()) {
            throw new IllegalArgumentException("pipeline name, when present, must be non-blank");
        }
    }

    /// The unnamed pipeline of a signal.
    public static PipelineId of(SignalDescriptor<?> signal) {
        return new PipelineId(signal, Optional.empty());
    }

    public static PipelineId of(SignalDescriptor<?> signal, String name) {
        return new PipelineId(signal, Optional.of(name));
    }

    /// The `signal[/name]` form.
    @Override
    public String toString() {
        return name.map(n -> signal.signalName() + "/" + n).orElseGet(signal::signalName);
    }
}
