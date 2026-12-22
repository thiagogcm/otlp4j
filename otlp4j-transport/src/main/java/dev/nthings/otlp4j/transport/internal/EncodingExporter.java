package dev.nthings.otlp4j.transport.internal;

import dev.nthings.otlp4j.codec.PayloadWire;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.FlushContext;
import dev.nthings.otlp4j.core.component.ShutdownContext;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.delivery.QueueObserver;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/// Encodes each payload before it enters an exporter queue, on the thread that submits it. The queue then
/// holds the encoded request alone, so its byte limit is the memory it retains, merging requests costs no
/// decoding, and a redelivery sends the same bytes again. A payload that cannot be exported, because it
/// does not marshal, because a client header to forward with it is invalid, or because it exceeds the
/// request limit and nothing will split it, is refused here, while its sender can still be told.
///
/// The queue also never holds a client header that has no use in it. A batching queue keeps the headers it
/// partitions by, and one that does not batch is given only the headers to forward, so a sender's
/// credentials do not wait in it with the telemetry.
///
/// @param <T> the signal's domain batch type
public final class EncodingExporter<T> implements Exporter<T> {

    private final Exporter<T> delegate;
    private final Provenance provenance;
    private final Set<String> forwardedHeaders;
    private final long maxRequestBytes;
    private final boolean batches;
    private final QueueObserver observer;

    /// Wraps `delegate`, which is the queue in front of the wire exporter.
    ///
    /// @param delegate         the queue to hand encoded payloads to
    /// @param id               the exporter's component id, for results this wrapper produces
    /// @param signal           the signal this exporter carries
    /// @param forwardedHeaders the names of the client headers the wire exporter forwards
    /// @param maxRequestBytes  the largest request the wire exporter sends
    /// @param batches          whether the queue batches, and so splits a payload that is larger than one
    ///                         request
    /// @param observer         told of refusals, like those of the queue itself
    public EncodingExporter(
            Exporter<T> delegate,
            ComponentId id,
            SignalDescriptor<T> signal,
            Set<String> forwardedHeaders,
            long maxRequestBytes,
            boolean batches,
            QueueObserver observer) {
        this.delegate = delegate;
        this.forwardedHeaders = forwardedHeaders;
        this.maxRequestBytes = maxRequestBytes;
        this.batches = batches;
        this.observer = observer;
        this.provenance = new Provenance(id, ComponentKind.EXPORTER, signal);
    }

    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
        ConsumeContext queued;
        Payload<T> encoded;
        try {
            var forwarded = ExportHeaders.forwarded(forwardedHeaders, context.metadata());
            queued = batches ? context : new ForwardedOnly(context, new ClientMetadata(Optional.empty(), forwarded));
            encoded = PayloadWire.encoded(data);
        } catch (RuntimeException e) {
            // Re-sending the same payload or header cannot change that.
            return refused(data, DeliveryResult.permanentFrom("failed to prepare the OTLP request", e, provenance));
        }
        var bytes = PayloadWire.size(encoded);
        if (bytes > maxRequestBytes && (!batches || encoded.itemCount() <= 1)) {
            return refused(data, DeliveryResult.permanent(
                    "OTLP request of " + bytes + " bytes exceeds maxRequestBytes=" + maxRequestBytes, provenance));
        }
        return delegate.consume(queued, encoded);
    }

    /// The context of `request` with only the client headers the exporter forwards.
    private record ForwardedOnly(ConsumeContext request, ClientMetadata metadata) implements ConsumeContext {

        @Override
        public Deadline deadline() {
            return request.deadline();
        }

        @Override
        public boolean isCancelled() {
            return request.isCancelled();
        }

        @Override
        public void onCancel(Runnable callback) {
            request.onCancel(callback);
        }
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
