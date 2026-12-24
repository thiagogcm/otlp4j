package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.signal.Signal;
import java.util.List;
import java.util.stream.Stream;

/// One wired pipeline, as a [PipelineBuilder] describes it.
///
/// @param id      the pipeline id, which carries the signal
/// @param sources what feeds the pipeline
/// @param stages  the processors, in the order a payload passes them
/// @param sinks   the exporters and connectors the pipeline ends in
record PipelineSpec(PipelineId id, List<PipelineSource<?>> sources, List<Stage> stages, List<PipelineTarget<?>> sinks) {

    Signal<?> signal() {
        return id.signal();
    }

    /// The connectors the pipeline ends in.
    List<ConnectorHandle<?, ?>> connectors() {
        return sinks.stream().<ConnectorHandle<?, ?>>mapMulti((sink, connectors) -> {
            if (sink instanceof ConnectorHandle<?, ?> connector) {
                connectors.accept(connector);
            }
        }).toList();
    }

    /// The registered components the pipeline is wired from.
    Stream<Object> handles() {
        return Stream.concat(sources.stream(), sinks.stream());
    }
}
