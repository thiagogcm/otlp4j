package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/// One wired pipeline: the sources that feed it, its ordered processor chain, and the sinks it ends
/// in. Package-private: [PipelineBuilder] produces it and [GatewayCompiler] consumes it.
///
/// @param id         the pipeline id, which carries the signal
/// @param sources    the receivers and connectors feeding the pipeline
/// @param processors the processor chain, in data-flow order
/// @param sinks      the exporters and connectors the pipeline ends in
record PipelineSpec(
        PipelineId id, List<PipelineSource> sources, List<ProcessorHandle> processors, List<PipelineTarget> sinks) {

    PipelineSpec {
        sources = List.copyOf(sources);
        processors = List.copyOf(processors);
        sinks = List.copyOf(sinks);
    }

    SignalDescriptor<?> signal() {
        return id.signal();
    }

    /// Renders `pipelines` as a Graphviz digraph, one edge per hop a payload can take.
    static String toDot(List<PipelineSpec> pipelines) {
        var edges = new LinkedHashSet<String>();
        for (var pipeline : pipelines) {
            var signal = pipeline.signal();
            var stages = new ArrayList<List<String>>();
            stages.add(pipeline.sources().stream().map(PipelineSpec::label).toList());
            for (var processor : pipeline.processors()) {
                stages.add(List.of("processor " + processor + " [" + pipeline.id() + "]"));
            }
            stages.add(pipeline.sinks().stream().map(sink -> label(sink, signal)).toList());
            for (var i = 0; i + 1 < stages.size(); i++) {
                for (var from : stages.get(i)) {
                    for (var to : stages.get(i + 1)) {
                        edges.add("  \"" + from + "\" -> \"" + to + "\" [signal=" + signal + "];\n");
                    }
                }
            }
        }
        return "digraph gateway {\n" + String.join("", edges) + "}";
    }

    private static String label(PipelineSource source) {
        return switch (source) {
            case ReceiverHandle receiver -> "receiver " + receiver;
            case ConnectorHandle connector -> "connector " + connector;
        };
    }

    private static String label(PipelineTarget sink, SignalDescriptor<?> signal) {
        return switch (sink) {
            case ExporterHandle exporter -> "exporter " + exporter + " (" + signal + ")";
            case ConnectorHandle connector -> "connector " + connector;
        };
    }
}
