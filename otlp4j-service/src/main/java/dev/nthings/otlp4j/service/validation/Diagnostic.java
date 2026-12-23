package dev.nthings.otlp4j.service.validation;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import java.util.Objects;
import java.util.Optional;

/// One problem in the wiring of a gateway.
///
/// @param code      the kind of problem
/// @param message   an explanation for people
/// @param component the component it is about, if any
/// @param pipeline  the pipeline it is about, if any
public record Diagnostic(
        DiagnosticCode code, String message, Optional<ComponentId> component, Optional<PipelineId> pipeline) {

    /// Rejects nulls.
    public Diagnostic {
        Objects.requireNonNull(code, "code");
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(component, "component");
        Objects.requireNonNull(pipeline, "pipeline");
    }

    /// @return a problem with a component in one pipeline
    public static Diagnostic of(
            DiagnosticCode code, String message, ComponentId component, PipelineId pipeline) {
        return new Diagnostic(code, message, Optional.of(component), Optional.of(pipeline));
    }

    /// @return a problem with a component as a whole
    public static Diagnostic ofComponent(DiagnosticCode code, String message, ComponentId component) {
        return new Diagnostic(code, message, Optional.of(component), Optional.empty());
    }

    /// @return a problem with a pipeline as a whole
    public static Diagnostic ofPipeline(DiagnosticCode code, String message, PipelineId pipeline) {
        return new Diagnostic(code, message, Optional.empty(), Optional.of(pipeline));
    }

    @Override
    public String toString() {
        var where = new StringBuilder();
        component.ifPresent(c -> where.append(" component=").append(c));
        pipeline.ifPresent(p -> where.append(" pipeline=").append(p));
        return code + ": " + message + where;
    }
}
