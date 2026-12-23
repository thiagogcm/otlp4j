package dev.nthings.otlp4j.service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/// The components and pipelines of one gateway, and how they connect.
///
/// Pipelines meet only where they share a component: a receiver that feeds several, an exporter that ends
/// several, or a connector that ends one and feeds another.
final class Topology {

    /// A connector that routes `from` into `into`, a pipeline that already feeds it.
    record Cycle(ConnectorHandle connector, PipelineSpec from, PipelineSpec into) {}

    private final List<ComponentHandle> components;
    private final List<PipelineSpec> pipelines;
    private final Map<PipelineSource, List<PipelineSpec>> fedBy = new HashMap<>();
    private final List<PipelineSpec> downstreamFirst = new ArrayList<>();
    private final List<Cycle> cycles = new ArrayList<>();

    Topology(List<ComponentHandle> components, List<PipelineSpec> pipelines) {
        this.components = components;
        this.pipelines = pipelines;
        for (var pipeline : pipelines) {
            for (var source : pipeline.sources()) {
                fedBy.computeIfAbsent(source, _ -> new ArrayList<>()).add(pipeline);
            }
        }
        var visited = new HashSet<PipelineSpec>();
        pipelines.forEach(pipeline -> visit(pipeline, visited));
    }

    private void visit(PipelineSpec pipeline, Set<PipelineSpec> visited) {
        if (!visited.add(pipeline)) {
            return;
        }
        for (var connector : pipeline.sinks(ConnectorHandle.class)) {
            for (var fed : fedBy(connector)) {
                if (visited.contains(fed) && !downstreamFirst.contains(fed)) {
                    cycles.add(new Cycle(connector, pipeline, fed));
                } else {
                    visit(fed, visited);
                }
            }
        }
        downstreamFirst.add(pipeline);
    }

    /// The components of one kind, in the order they were registered.
    <H extends ComponentHandle> List<H> components(Class<H> kind) {
        return components.stream().filter(kind::isInstance).map(kind::cast).toList();
    }

    /// The pipelines in the order they were declared.
    List<PipelineSpec> pipelines() {
        return pipelines;
    }

    /// The pipelines, each after every pipeline its connectors feed. Complete only without [#cycles()].
    List<PipelineSpec> downstreamFirst() {
        return downstreamFirst;
    }

    List<Cycle> cycles() {
        return cycles;
    }

    /// The pipelines `source` feeds, in the order they were declared.
    List<PipelineSpec> fedBy(PipelineSource source) {
        return fedBy.getOrDefault(source, List.of());
    }

    /// The pipelines that end in `sink`, in the order they were declared.
    List<PipelineSpec> feeding(PipelineTarget sink) {
        return pipelines.stream().filter(pipeline -> pipeline.sinks().contains(sink)).toList();
    }
}
