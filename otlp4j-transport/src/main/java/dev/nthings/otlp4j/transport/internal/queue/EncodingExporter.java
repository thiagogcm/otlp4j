package dev.nthings.otlp4j.transport.internal.queue;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.delivery.QueueObserver;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.internal.client.ExportHeaders;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/// Encodes each payload before it enters an exporter's queue, on the thread that submits it. The queue then
/// holds the encoded request alone, so its byte limit is the memory it retains, merging requests costs no
/// decoding, and a redelivery sends the same bytes again. A payload that can never be exported is refused
/// here, while its sender can still be told.
///
/// The queue never holds a client header that has no use in it. One that batches keeps the headers it
/// partitions by, and one that does not is given only the headers to forward, so a sender's credentials do
/// not wait in it with the telemetry.
final class EncodingExporter<T> implements Exporter<T> {

    private final Exporter<T> queue;
    private final Provenance provenance;
    private final Set<String> forwardedHeaders;
    private final long maxRequestBytes;
    private final boolean batches;
    private final QueueObserver observer;

    /// @param batches  whether the queue batches, and so splits a payload larger than one request
    /// @param observer told of refusals, like those of the queue itself
    EncodingExporter(Exporter<T> queue, Provenance provenance, OtlpExporterConfig config, boolean batches,
            QueueObserver observer) {
        this.queue = queue;
        this.provenance = provenance;
        this.forwardedHeaders = config.forwardedHeaders();
        this.maxRequestBytes = config.maxRequestBytes();
        this.batches = batches;
        this.observer = observer;
    }

    @Override
    public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<T> data) {
        ConsumeContext queued;
        Payload<T> encoded;
        try {
            var forwarded = ExportHeaders.forwarded(forwardedHeaders, context.metadata());
            queued = batches ? context : new ForwardedOnly(context, new ClientMetadata(forwarded));
            encoded = ExportRequests.encoded(data);
        } catch (RuntimeException e) {
            // Re-sending the same payload or header cannot change that.
            return refused(data, DeliveryResult.permanentFrom("failed to prepare the OTLP request", e, provenance));
        }
        var bytes = ExportRequests.size(encoded);
        if (bytes > maxRequestBytes && (!batches || encoded.itemCount() <= 1)) {
            return refused(data, DeliveryResult.permanent(
                    "OTLP request of " + bytes + " bytes exceeds maxRequestBytes=" + maxRequestBytes, provenance));
        }
        return queue.consume(queued, encoded);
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

    private CompletionStage<DeliveryResult> refused(Payload<T> data, DeliveryResult.Rejected refusal) {
        observer.refused(data.itemCount(), refusal);
        return CompletableFuture.completedFuture(refusal);
    }

    @Override
    public void start() throws Exception {
        queue.start();
    }

    @Override
    public FlushReport flush(TimeBudget budget) throws Exception {
        return queue.flush(budget);
    }

    @Override
    public void shutdown(TimeBudget budget) throws Exception {
        queue.shutdown(budget);
    }

    @Override
    public String toString() {
        return queue.toString();
    }
}
