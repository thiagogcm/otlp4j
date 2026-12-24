package dev.nthings.otlp4j.service;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/// Renders pipelines as a Graphviz graph, with one edge per hop a payload can take.
final class GraphvizRenderer {

    private GraphvizRenderer() {}

    static String render(List<PipelineSpec> pipelines) {
        var edges = new LinkedHashSet<String>();
        for (var pipeline : pipelines) {
            var stages = stages(pipeline);
            for (var i = 0; i + 1 < stages.size(); i++) {
                for (var from : stages.get(i)) {
                    for (var to : stages.get(i + 1)) {
                        edges.add("  \"%s\" -> \"%s\" [signal=%s];\n".formatted(from, to, pipeline.signal()));
                    }
                }
            }
        }
        return "digraph gateway {\n" + String.join("", edges) + "}";
    }

    /// The labels of what a payload passes, in order. Each signal has its own instance of an exporter, so the label of
    /// an exporter says which one it is.
    private static List<List<String>> stages(PipelineSpec pipeline) {
        var stages = new ArrayList<List<String>>();
        stages.add(pipeline.sources().stream().map(source -> ((ComponentHandle) source).key().toString()).toList());
        pipeline.stages().forEach(stage -> stages.add(List.of(stage.key().toString())));
        stages.add(pipeline.sinks().stream().map(sink -> switch (sink) {
            case ExporterHandle exporter -> exporter.key() + " (" + pipeline.signal() + ")";
            case ConnectorHandle<?, ?> connector -> connector.key().toString();
        }).toList());
        return stages;
    }
}
