package dev.nthings.otlp4j.service;

import static java.util.stream.Collectors.toCollection;

import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.SignalPair;
import dev.nthings.otlp4j.service.validation.Diagnostic;
import dev.nthings.otlp4j.service.validation.DiagnosticCode;
import dev.nthings.otlp4j.service.validation.GraphValidationException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/// Finds what the handle types cannot rule out in a gateway's wiring: missing endpoints, unsupported
/// signals, misused connectors, unused components and cycles.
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
        topology.components(ConnectorHandle.class).forEach(validator::connector);
        validator.unreferenced();
        topology.cycles().forEach(validator::cycle);
        if (!validator.diagnostics.isEmpty()) {
            throw new GraphValidationException(validator.diagnostics);
        }
    }

    private void pipeline(PipelineSpec pipeline) {
        if (pipeline.components().isEmpty()) {
            report(DiagnosticCode.EMPTY_PIPELINE, pipeline, "pipeline is empty");
            return;
        }
        if (pipeline.sources().isEmpty()) {
            report(DiagnosticCode.PIPELINE_NO_RECEIVERS, pipeline, "pipeline has no receivers");
        }
        if (pipeline.sinks().isEmpty()) {
            report(DiagnosticCode.PIPELINE_NO_EXPORTERS, pipeline, "pipeline has no exporters");
        }
        // Whether a connector supports the signal depends on the pipelines on both of its sides.
        for (var source : pipeline.sources()) {
            if (source instanceof ReceiverHandle receiver) {
                signalSupport(DiagnosticCode.RECEIVER_SIGNAL_UNSUPPORTED, "receiver", receiver, pipeline);
            }
        }
        for (var exporter : pipeline.sinks(ExporterHandle.class)) {
            signalSupport(DiagnosticCode.EXPORTER_SIGNAL_UNSUPPORTED, "exporter", exporter, pipeline);
        }
        var seen = new HashSet<ProcessorHandle>();
        for (var processor : pipeline.processors()) {
            if (seen.add(processor)) {
                signalSupport(DiagnosticCode.PROCESSOR_SIGNAL_UNSUPPORTED, "processor", processor, pipeline);
            } else {
                diagnostics.add(Diagnostic.of(DiagnosticCode.DUPLICATE_PROCESSOR_IN_PIPELINE,
                        "processor " + processor + " appears more than once in this pipeline",
                        processor.id(), pipeline.id()));
            }
        }
    }

    private void signalSupport(DiagnosticCode code, String kind, ComponentHandle component, PipelineSpec pipeline) {
        if (!component.supports(pipeline.signal())) {
            diagnostics.add(Diagnostic.of(code,
                    kind + " " + component + " does not support " + pipeline.signal(),
                    component.id(), pipeline.id()));
        }
    }

    /// One connector instance bridges exactly one signal pair, so the pipelines on its two sides must add
    /// up to one pair that it supports.
    private void connector(ConnectorHandle connector) {
        var inputs = signals(topology.feeding(connector));
        var outputs = signals(topology.fedBy(connector));
        if (inputs.isEmpty() && outputs.isEmpty()) {
            return; // reported as unreferenced
        }
        if (outputs.isEmpty()) {
            report(DiagnosticCode.CONNECTOR_USED_AS_EXPORTER_ONLY, connector,
                    "connector " + connector + " is routed as an exporter but never as a receiver");
            return;
        }
        if (inputs.isEmpty()) {
            report(DiagnosticCode.CONNECTOR_USED_AS_RECEIVER_ONLY, connector,
                    "connector " + connector + " is routed as a receiver but never as an exporter");
            return;
        }
        for (var from : inputs) {
            for (var to : outputs) {
                if (!connector.supportedPairs().contains(new SignalPair<>(from, to))) {
                    report(DiagnosticCode.CONNECTOR_PAIR_UNSUPPORTED, connector,
                            "connector " + connector + " does not support the pair " + from + " -> " + to);
                }
            }
        }
        if (inputs.size() > 1 || outputs.size() > 1) {
            report(DiagnosticCode.CONNECTOR_MULTIPLE_DISTINCT_PAIRS, connector,
                    "connector " + connector + " bridges more than one distinct signal pair (inputs " + inputs
                            + ", outputs " + outputs + "); one connector bridges one pair, so register a "
                            + "connector per pair");
        }
    }

    private static Set<SignalDescriptor<?>> signals(List<PipelineSpec> pipelines) {
        return pipelines.stream().map(PipelineSpec::signal).collect(toCollection(LinkedHashSet::new));
    }

    private void unreferenced() {
        var referenced = new HashSet<Object>();
        topology.pipelines().forEach(pipeline -> referenced.addAll(pipeline.components()));
        for (var component : topology.components(ComponentHandle.class)) {
            if (!referenced.contains(component)) {
                report(DiagnosticCode.ORPHANED_COMPONENT, component,
                        "component " + component + " is configured but never referenced");
            }
        }
    }

    private void cycle(Topology.Cycle cycle) {
        diagnostics.add(Diagnostic.of(DiagnosticCode.CYCLE_DETECTED,
                "connector " + cycle.connector() + " routes pipeline " + cycle.from().id() + " into pipeline "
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
