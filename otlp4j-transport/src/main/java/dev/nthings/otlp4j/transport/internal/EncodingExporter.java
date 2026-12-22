package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.FlushContext;
import dev.nthings.otlp4j.core.component.ShutdownContext;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.delivery.QueueObserver;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/// Encodes each payload before it enters an exporter queue, on the thread that submits it. The queue then
/// holds the encoded request alone, so its byte limit is the memory it retains, merging requests costs no
/// decoding, and a redelivery sends the same bytes again. A payload that cannot be exported, because it
/// does not marshal or because it exceeds the request limit and nothing will split it, is refused here,
/// while its sender can still be told.
///
/// @param <T> the signal's domain batch type
public final class EncodingExporter<T> implements Exporter<T> {

    private final Exporter<T> delegate;
    private final Provenance provenance;
    private final long maxRequestBytes;
    private final boolean splits;
    private final QueueObserver observer;

    /// Wraps `delegate`, which is the queue in front of the wire exporter.
    ///
    /// @param delegate        the queue to hand encoded payloads to
    /// @param id              the exporter's component id, for results this wrapper produces
    /// @param signal          the signal this exporter carries
    /// @param maxRequestBytes the largest request the wire exporter sends
    /// @param splits          whether the queue splits a payload that is larger than one request
    /// @param observer        told of refusals, like those of the queue itself
    public EncodingExporter(
            Exporter<T> delegate,
            ComponentId id,
            SignalDescriptor<T> signal,
            long maxRequestBytes,
            boolean splits,
            QueueObserver observer) {
        this.delegate = delegate;
        this.maxRequestBytes = maxRequestBytes;
        this.splits = splits;
        this.observer = observer;
        this.provenance = new Provenance(id, ComponentKind.EXPORTER, signal);
    }

    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
        Payload<T> encoded;
        try {
            encoded = PayloadWire.encoded(data);
        } catch (RuntimeException e) {
            // The payload cannot be marshalled; re-sending the same payload cannot change that.
            return refused(data, DeliveryResult.permanentFrom("failed to prepare the OTLP request", e, provenance));
        }
        var bytes = PayloadWire.size(encoded);
        if (bytes > maxRequestBytes && (!splits || encoded.itemCount() <= 1)) {
            return refused(data, DeliveryResult.permanent(
                    "OTLP request of " + bytes + " bytes exceeds maxRequestBytes=" + maxRequestBytes, provenance));
        }
        return delegate.consume(context, encoded);
    }

    private CompletionStage<DeliveryResult> refused(Payload<T> data, DeliveryResult refusal) {
        if (refusal instanceof DeliveryResult.Rejected rejected) {
            observer.refused(data.itemCount(), rejected);
        }
        return CompletableFuture.completedFuture(refusal);
    }

    @Override
    public CompletionStage<Void> start() {
        return delegate.start();
    }

    @Override
    public CompletionStage<FlushReport> flush(FlushContext context) {
        return delegate.flush(context);
    }

    @Override
    public CompletionStage<Void> shutdown(ShutdownContext context) {
        return delegate.shutdown(context);
    }

    @Override
    public String toString() {
        return delegate.toString();
    }
}
