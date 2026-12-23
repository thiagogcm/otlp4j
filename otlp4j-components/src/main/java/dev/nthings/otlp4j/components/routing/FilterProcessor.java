package dev.nthings.otlp4j.components.routing;

import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.Attributes;
import java.util.concurrent.CompletionStage;
import java.util.function.Predicate;

/// Forwards the resource groups that the configuration keeps. Only a payload with both kept and discarded
/// groups is decoded, to drop the latter.
final class FilterProcessor<T> implements Processor<T> {

    private final SignalDescriptor<T> signal;
    private final Provenance provenance;
    private final FilterConfig config;
    private final SignalConsumer<T> next;
    private final GatewayMetrics.LongCounter dropped;

    FilterProcessor(CreateContext ctx, SignalDescriptor<T> signal, FilterConfig config, SignalConsumer<T> next) {
        this.signal = signal;
        this.provenance = new Provenance(ctx.id(), ComponentKind.PROCESSOR, signal);
        this.config = config;
        this.next = next;
        this.dropped = ctx.base().metrics().counter("otlp4j.processor.dropped.items", "{item}",
                "items a processor discarded on purpose", GatewayMetrics.attributes(ctx.id(), signal));
    }

    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
        var included = config.include().matcher(data, context);
        var excluded = config.exclude().matcher(data, context);
        Predicate<Attributes> keep = resource -> included.test(resource) && !excluded.test(resource);

        var resources = data.resourceAttributes();
        if (resources.isEmpty()) {
            // No resource condition can hold, and the other conditions still decide.
            return keep.test(Attributes.empty()) ? next.consume(context, data) : discard(data);
        }
        var kept = resources.stream().filter(keep).count();
        if (kept == 0) {
            return discard(data);
        }
        if (kept == resources.size()) {
            return next.consume(context, data);
        }
        var rest = data.withData(
                signal.filterResources(data.data(), resource -> keep.test(resource.attributes())));
        dropped.add(data.itemCount() - rest.itemCount());
        return next.consume(context, rest);
    }

    private CompletionStage<DeliveryResult> discard(Payload<T> data) {
        dropped.add(data.itemCount());
        return DeliveryResult.acceptedStage(provenance);
    }
}
