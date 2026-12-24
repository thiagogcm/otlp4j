package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.service.validation.Diagnostic;
import dev.nthings.otlp4j.service.validation.DiagnosticCode;
import dev.nthings.otlp4j.service.validation.GraphValidationException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/// Finds what the handle types cannot rule out in a gateway's wiring: missing endpoints, unsupported
/// signals, connectors with a loose end, unused components and cycles.
final class GraphValidator {

    private final Topology topology;
    private final List<Diagnostic> diagnostics = new ArrayList<>();

    private GraphValidator(Topology topology) {
        this.topology = topology;
    }

    /// @throws GraphValidationException with every problem of the topology, when it has any
    static void validate(Topology topology) {
        var validator = new GraphValidator(topology);
        topology.pipelines().forEach(validator::pipeline);
        topology.components().forEach(validator::component);
        validator.unreferenced();
        topology.cycles().forEach(validator::cycle);
        if (!validator.diagnostics.isEmpty()) {
            throw new GraphValidationException(validator.diagnostics);
        }
    }

    private void pipeline(PipelineSpec pipeline) {
        if (pipeline.sources().isEmpty() && pipeline.stages().isEmpty() && pipeline.sinks().isEmpty()) {
            report(DiagnosticCode.EMPTY_PIPELINE, pipeline, "pipeline is empty");
            return;
        }
        if (pipeline.sources().isEmpty()) {
            report(DiagnosticCode.PIPELINE_NO_RECEIVERS, pipeline, "pipeline has no receivers");
        }
        if (pipeline.sinks().isEmpty()) {
            report(DiagnosticCode.PIPELINE_NO_EXPORTERS, pipeline, "pipeline has no exporters");
        }
        // The types of the other handles carry the signal.
        for (var source : pipeline.sources()) {
            if (source instanceof ReceiverHandle receiver && !receiver.factory().supports(pipeline.signal())) {
                unsupported(DiagnosticCode.RECEIVER_SIGNAL_UNSUPPORTED, receiver.key(), pipeline);
            }
        }
        for (var stage : pipeline.stages()) {
            if (!stage.factory().supports(pipeline.signal())) {
                unsupported(DiagnosticCode.PROCESSOR_SIGNAL_UNSUPPORTED, stage.key(), pipeline);
            }
        }
        for (var sink : pipeline.sinks()) {
            if (sink instanceof ExporterHandle exporter && !exporter.factory().supports(pipeline.signal())) {
                unsupported(DiagnosticCode.EXPORTER_SIGNAL_UNSUPPORTED, exporter.key(), pipeline);
            }
        }
    }

    private void unsupported(DiagnosticCode code, ComponentKey component, PipelineSpec pipeline) {
        diagnostics.add(Diagnostic.of(
                code, component + " does not support " + pipeline.signal(), component.id(), pipeline.id()));
    }

    /// A connector carries telemetry only when a pipeline ends in it and it feeds another.
    private void component(ComponentHandle component) {
        if (!(component instanceof ConnectorHandle<?, ?> connector)) {
            return;
        }
        var fed = topology.isFed(connector);
        var feeds = !topology.fedBy(connector).isEmpty();
        if (fed && !feeds) {
            report(DiagnosticCode.CONNECTOR_USED_AS_EXPORTER_ONLY, connector,
                    connector.key() + " ends a pipeline but feeds none");
        }
        if (feeds && !fed) {
            report(DiagnosticCode.CONNECTOR_USED_AS_RECEIVER_ONLY, connector,
                    connector.key() + " feeds a pipeline but ends none");
        }
    }

    private void unreferenced() {
        var referenced = new HashSet<Object>();
        topology.pipelines().forEach(pipeline -> pipeline.handles().forEach(referenced::add));
        for (var component : topology.components()) {
            if (!referenced.contains(component)) {
                report(DiagnosticCode.ORPHANED_COMPONENT, component,
                        component.key() + " is registered but no pipeline uses it");
            }
        }
    }

    private void cycle(Topology.Cycle cycle) {
        diagnostics.add(Diagnostic.of(DiagnosticCode.CYCLE_DETECTED,
                cycle.connector().key() + " routes pipeline " + cycle.from().id() + " into pipeline "
                        + cycle.into().id() + ", which already feeds it",
                cycle.connector().id(), cycle.from().id()));
    }

    private void report(DiagnosticCode code, PipelineSpec pipeline, String message) {
        diagnostics.add(Diagnostic.ofPipeline(code, message, pipeline.id()));
    }

    private void report(DiagnosticCode code, ComponentHandle component, String message) {
        diagnostics.add(Diagnostic.ofComponent(code, message, component.id()));
    }
}
