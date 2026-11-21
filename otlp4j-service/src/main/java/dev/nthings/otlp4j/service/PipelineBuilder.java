package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.pipeline.PipelineId;
import java.util.List;

/// The typed DSL a [GatewayBuilder#pipeline] block receives to wire one pipeline from registration
/// handles: `p -> p.from(in).via(enrich, redact).to(out, spanCount)`. Every argument is a handle its
/// builder returned, so referencing an unregistered or wrong-kind component is a compile error.
///
/// Each of the three clauses may be called at most once.
public final class PipelineBuilder {

    private final GatewayBuilder owner;
    private List<PipelineSource> sources;
    private List<ProcessorHandle> processors;
    private List<PipelineTarget> sinks;

    PipelineBuilder(GatewayBuilder owner) {
        this.owner = owner;
    }

    /// Sets the pipeline's head from receiver, input, and connector handles.
    ///
    /// @param sources the pipeline sources feeding this pipeline
    /// @return this builder
    public PipelineBuilder from(PipelineSource... sources) {
        if (this.sources != null) {
            throw new IllegalStateException("from(...) was already set for this pipeline");
        }
        this.sources = owned(sources);
        return this;
    }

    /// Sets the pipeline's ordered processor chain.
    ///
    /// @param chain the processor handles, applied in order
    /// @return this builder
    public PipelineBuilder via(ProcessorHandle... chain) {
        if (processors != null) {
            throw new IllegalStateException("via(...) was already set for this pipeline");
        }
        processors = owned(chain);
        return this;
    }

    /// Sets the pipeline's terminals from exporter and connector handles.
    ///
    /// @param targets the pipeline targets this pipeline feeds
    /// @return this builder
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
            if (handle == null) {
                throw new IllegalArgumentException("pipeline handle must be non-null");
            }
            if (!(handle instanceof ComponentHandle component) || component.owner() != owner) {
                throw new IllegalArgumentException("component handle belongs to another builder");
            }
        }
        return List.of(handles);
    }
}
