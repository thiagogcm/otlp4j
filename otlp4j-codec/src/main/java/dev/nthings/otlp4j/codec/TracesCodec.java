package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.model.TracesData.ResourceSpans;
import dev.nthings.otlp4j.model.TracesData.ScopeSpans;

final class TracesCodec implements RequestCodec<TracesData> {

    private static final Envelope<ResourceSpans, ScopeSpans, Span> ENVELOPE = new Envelope<>(
            new Envelope.Group<>(
                    ResourceSpans::new, ResourceSpans::resource, ResourceSpans::schemaUrl, ResourceSpans::scopeSpans),
            new Envelope.Group<>(ScopeSpans::new, ScopeSpans::scope, ScopeSpans::schemaUrl, ScopeSpans::spans));

    private final SizeEstimate estimate = new SizeEstimate();

    @Override
    public Signal<TracesData> signal() {
        return Signal.TRACES;
    }

    @Override
    public MessageType type() {
        return OtlpMessages.TRACES;
    }

    @Override
    public TracesData decode(WireBytes request) {
        return new TracesData(ENVELOPE.read(new WireReader(request), StringTable.NONE, SpanCodec::read));
    }

    @Override
    public WireBytes encode(TracesData batch) {
        var items = batch.itemCount();
        var out = new WireWriter(estimate.of(items));
        ENVELOPE.write(out, batch.resourceSpans(), StringIndex.NONE, SpanCodec::write);
        estimate.learn(items, out.size());
        return out.toWireBytes();
    }
}
