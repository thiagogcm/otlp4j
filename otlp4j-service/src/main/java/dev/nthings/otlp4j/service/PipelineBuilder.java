package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.BatchHandler;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.service.internal.FunctionStage;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/// Wires one pipeline of a [GatewayBuilder], from what feeds it to where it ends.
///
/// ```java
/// gateway.traces().from(receiver).map(this::mask).via(MemoryLimiter.defaults()).to(collector);
/// ```
///
/// A payload passes the stages in the order they were added. It goes to every target, and its sender gets one answer
/// for all of them.
///
/// @param <T> the batches of the pipeline's signal
public final class PipelineBuilder<T extends SignalData> {

    private final GatewayBuilder owner;
    private final PipelineId id;
    private final Set<PipelineSource<?>> sources = new LinkedHashSet<>();
    private final List<Stage> stages = new ArrayList<>();
    private final Set<PipelineTarget<?>> targets = new LinkedHashSet<>();

    PipelineBuilder(GatewayBuilder owner, PipelineId id) {
        this.owner = owner;
        this.id = id;
    }

    /// Feeds the pipeline from `sources`, besides those it already has.
    @SafeVarargs
    public final PipelineBuilder<T> from(PipelineSource<? super T>... sources) {
        for (var source : sources) {
            this.sources.add(owned(source));
        }
        return this;
    }

    /// Lets through the batches `predicate` accepts. The others are accepted from their sender and dropped.
    public PipelineBuilder<T> filter(Predicate<? super T> predicate) {
        return via(FunctionStage.filter(id.signal(), predicate));
    }

    /// Replaces each batch with what `transform` returns for it, which must not be null.
    public PipelineBuilder<T> map(UnaryOperator<T> transform) {
        return via(FunctionStage.map(id.signal(), transform));
    }

    /// Adds a processor, named after the pipeline: `type/traces`, and `type/traces/2` for a second one of the type.
    public PipelineBuilder<T> via(ProcessorFactory factory) {
        var ofType = stages.stream().filter(stage -> stage.id().type().equals(factory.type())).count();
        return via(ofType == 0 ? id.toString() : id + "/" + (ofType + 1), factory);
    }

    /// Adds a processor under a name of its own, which its metrics and logs carry.
    public PipelineBuilder<T> via(String name, ProcessorFactory factory) {
        var stage = new Stage(new ComponentId(factory.type(), name), factory);
        owner.claim(stage.key());
        stages.add(stage);
        return this;
    }

    /// Ends the pipeline in `targets`, besides those it already has.
    @SafeVarargs
    public final PipelineBuilder<T> to(PipelineTarget<? super T>... targets) {
        for (var target : targets) {
            this.targets.add(owned(target));
        }
        return this;
    }

    /// Ends the pipeline in an exporter of its own, named after the pipeline: `type/traces`. To have pipelines share
    /// one, with its connections, register it with [GatewayBuilder#exporter(ExporterFactory)].
    public PipelineBuilder<T> to(ExporterFactory factory) {
        return to(id.toString(), factory);
    }

    /// Ends the pipeline in an exporter of its own under a name, which a second one of a type needs.
    public PipelineBuilder<T> to(String name, ExporterFactory factory) {
        return to(owner.exporter(name, factory));
    }

    /// Ends the pipeline in a function. A batch is accepted when the function returns, and rejected retryably when it
    /// throws.
    ///
    /// @param type names the function in metrics and logs, together with the pipeline: `type/traces`
    public PipelineBuilder<T> to(String type, BatchHandler<? super T> handler) {
        Objects.requireNonNull(handler, "handler");
        return to(ExporterFactory.ofConsumer(type, (_, payload) -> {
            // Only this pipeline has the exporter, so the batch is one of its signal.
            @SuppressWarnings("unchecked")
            var batch = (T) payload.data();
            handler.handle(batch);
            return DeliveryResult.accepted();
        }));
    }

    PipelineSpec toSpec() {
        return new PipelineSpec(id, List.copyOf(sources), List.copyOf(stages), List.copyOf(targets));
    }

    private <H> H owned(H handle) {
        Objects.requireNonNull(handle, "handle");
        if (((ComponentHandle) handle).owner() != owner) {
            throw new IllegalArgumentException("component " + handle + " belongs to another builder");
        }
        return handle;
    }
}
