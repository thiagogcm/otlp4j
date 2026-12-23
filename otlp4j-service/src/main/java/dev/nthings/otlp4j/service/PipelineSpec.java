package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.List;
import java.util.stream.Stream;

/// One wired pipeline, as a [PipelineBuilder] describes it.
///
/// @param id         the pipeline id, which carries the signal
/// @param sources    the receivers and connectors that feed the pipeline
/// @param processors the processor chain, in the order a payload passes it
/// @param sinks      the exporters and connectors the pipeline ends in
record PipelineSpec(
        PipelineId id, List<PipelineSource> sources, List<ProcessorHandle> processors, List<PipelineTarget> sinks) {

    SignalDescriptor<?> signal() {
        return id.signal();
    }

    <S extends PipelineTarget> List<S> sinks(Class<S> kind) {
        return sinks.stream().filter(kind::isInstance).map(kind::cast).toList();
    }

    /// Everything the pipeline is made of.
    List<Object> components() {
        return Stream.of(sources, processors, sinks).<Object>flatMap(List::stream).toList();
    }
}
