package dev.nthings.otlp4j.components.sampling;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;

/// The metrics of a tail sampler, besides those of its rules.
final class SamplerMetrics implements AutoCloseable {

    private final GatewayMetrics.LongCounter dropped;
    private final GatewayMetrics.LongCounter refused;
    private final GatewayMetrics.LongCounter late;
    private final GatewayMetrics.LongCounter early;
    private final GatewayMetrics.Registration held;

    SamplerMetrics(ComponentContext ctx, HeldMemory memory) {
        var metrics = ctx.metrics();
        var attributes = GatewayMetrics.attributes(ctx.id(), Signal.TRACES);
        this.dropped = metrics.counter("otlp4j.processor.dropped.items", "{item}",
                "items a processor discarded on purpose", attributes);
        this.refused = metrics.counter("otlp4j.processor.refused.items", "{item}",
                "items a processor refused to take", attributes);
        this.late = metrics.counter("otlp4j.sampler.late.items", "{item}",
                "items that arrived after the decision about their trace", attributes);
        this.early = metrics.counter("otlp4j.sampler.early.traces", "{trace}",
                "traces decided before their time because the memory was full", attributes);
        this.held = metrics.gauge("otlp4j.sampler.held.bytes", "By",
                "estimated heap of the items held", attributes, memory::bytes);
    }

    void dropped(long items) {
        dropped.add(items);
    }

    void refused(long items) {
        refused.add(items);
    }

    void late(long items) {
        late.add(items);
    }

    void decidedEarly() {
        early.add(1);
    }

    @Override
    public void close() {
        held.close();
    }
}
