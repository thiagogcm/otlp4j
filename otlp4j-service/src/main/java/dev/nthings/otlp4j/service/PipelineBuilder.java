package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.pipeline.PipelineId;
import java.util.List;
import java.util.Objects;

/// Wires one pipeline from the handles of a [GatewayBuilder]. Each clause can be set once.
public final class PipelineBuilder {

    private final GatewayBuilder owner;
    private List<PipelineSource> sources;
    private List<ProcessorHandle> processors;
    private List<PipelineTarget> sinks;

    PipelineBuilder(GatewayBuilder owner) {
        this.owner = owner;
    }

    /// What feeds the pipeline.
    public PipelineBuilder from(PipelineSource... sources) {
        if (this.sources != null) {
            throw new IllegalStateException("from(...) was already set for this pipeline");
        }
        this.sources = owned(sources);
        return this;
    }

    /// The processors every payload passes, in order.
    public PipelineBuilder via(ProcessorHandle... chain) {
        if (processors != null) {
            throw new IllegalStateException("via(...) was already set for this pipeline");
        }
        processors = owned(chain);
        return this;
    }

    /// Where the pipeline ends.
    public PipelineBuilder to(PipelineTarget... targets) {
        if (sinks != null) {
            throw new IllegalStateException("to(...) was already set for this pipeline");
        }
        sinks = owned(targets);
        return this;
    }

    PipelineSpec toSpec(PipelineId id) {
        return new PipelineSpec(
                id,
                sources == null ? List.of() : sources,
                processors == null ? List.of() : processors,
                sinks == null ? List.of() : sinks);
    }

    private <H> List<H> owned(H[] handles) {
        for (var handle : handles) {
            Objects.requireNonNull(handle, "handle");
            if (((ComponentHandle) handle).owner() != owner) {
                throw new IllegalArgumentException("component handle belongs to another builder");
            }
        }
        return List.of(handles);
    }
}
