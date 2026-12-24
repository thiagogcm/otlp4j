package dev.nthings.otlp4j.components.routing;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;

/// Forwards the resource groups that a condition holds for. Only a payload with both kept and discarded
/// groups is decoded, to drop the latter.
final class FilterProcessor<T extends SignalData> implements Processor<T> {

    private final Signal<T> signal;
    private final Match kept;
    private final Downstream<T> next;
    private final GatewayMetrics.LongCounter dropped;

    FilterProcessor(ComponentContext ctx, Signal<T> signal, Match kept, Downstream<T> next) {
        this.signal = signal;
        this.kept = kept;
        this.next = next;
        this.dropped = ctx.metrics().counter("otlp4j.processor.dropped.items", "{item}",
                "items a processor discarded on purpose", GatewayMetrics.attributes(ctx.id(), signal));
    }

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> data) throws InterruptedException {
        var keep = kept.on(context, data);
        var resources = data.resourceAttributes();
        if (resources.isEmpty()) {
            // No resource condition can hold, and the other conditions still decide.
            return keep.test(Attributes.empty()) ? next.consume(context, data) : discard(data);
        }
        var matching = resources.stream().filter(keep).count();
        if (matching == 0) {
            return discard(data);
        }
        if (matching == resources.size()) {
            return next.consume(context, data);
        }
        var rest = data.withData(
                signal.filterResources(data.data(), resource -> keep.test(resource.attributes())));
        dropped.add(data.itemCount() - rest.itemCount());
        return next.consume(context, rest);
    }

    @Override
    public boolean answersAtOnce() {
        return next.answersAtOnce();
    }

    private DeliveryResult discard(Payload<T> data) {
        dropped.add(data.itemCount());
        return DeliveryResult.accepted();
    }
}
