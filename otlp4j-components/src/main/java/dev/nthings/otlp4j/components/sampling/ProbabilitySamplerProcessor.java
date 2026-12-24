package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.TracesData;

/// Forwards the spans whose trace a threshold keeps.
final class ProbabilitySamplerProcessor implements Processor<TracesData> {

    private final Threshold threshold;
    private final Downstream<TracesData> next;
    private final GatewayMetrics.LongCounter dropped;

    ProbabilitySamplerProcessor(ComponentContext ctx, Threshold threshold, Downstream<TracesData> next) {
        this.threshold = threshold;
        this.next = next;
        this.dropped = ctx.metrics().counter("otlp4j.processor.dropped.items", "{item}",
                "items a processor discarded on purpose", GatewayMetrics.attributes(ctx.id(), Signal.TRACES));
    }

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<TracesData> payload) throws InterruptedException {
        var arrived = payload.data();
        var kept = arrived.filterSpans(span -> threshold.keeps(SpanSampling.randomness(span)));
        dropped.add(arrived.spanCount() - kept.spanCount());
        if (kept.isEmpty()) {
            return DeliveryResult.accepted();
        }
        return next.consume(context, payload.withData(kept.mapSpans(span -> SpanSampling.mark(span, threshold))));
    }

    @Override
    public boolean answersAtOnce() {
        return next.answersAtOnce();
    }
}
