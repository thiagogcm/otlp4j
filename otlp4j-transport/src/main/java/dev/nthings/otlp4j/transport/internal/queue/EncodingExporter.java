package dev.nthings.otlp4j.transport.internal.queue;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.delivery.QueuedExporter;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.util.function.UnaryOperator;

/// Encodes each payload before it enters an exporter's queue, on the thread that submits it. The queue then
/// holds the encoded request alone, so its byte limit is the memory it retains, merging requests costs no
/// decoding, and a redelivery sends the same bytes again. A payload that can never be exported is refused
/// here, while its sender can still be told.
final class EncodingExporter<T extends SignalData> implements Exporter<T> {

    private final QueuedExporter<T> queue;
    private final UnaryOperator<ConsumeContext> held;
    private final long maxRequestBytes;
    private final boolean batches;

    /// @param held            what the queue is to hold of the context of a payload
    /// @param maxRequestBytes the largest request the exporter behind the queue sends
    /// @param batches         whether the queue batches, and so splits a payload larger than one request
    EncodingExporter(
            QueuedExporter<T> queue, UnaryOperator<ConsumeContext> held, long maxRequestBytes, boolean batches) {
        this.queue = queue;
        this.held = held;
        this.maxRequestBytes = maxRequestBytes;
        this.batches = batches;
    }

    @Override
    public DeliveryResult consume(ConsumeContext context, Payload<T> data) {
        ConsumeContext queued;
        Payload<T> encoded;
        try {
            queued = held.apply(context);
            encoded = ExportRequests.encoded(data);
        } catch (RuntimeException e) {
            // Re-sending the same payload or header cannot change that.
            return queue.refuse(
                    data, DeliveryResult.permanentFrom("failed to prepare the OTLP request", e));
        }
        var bytes = ExportRequests.size(encoded);
        if (bytes > maxRequestBytes && (!batches || encoded.itemCount() <= 1)) {
            return queue.refuse(data, DeliveryResult.tooLarge(
                    "OTLP request of " + bytes + " bytes exceeds maxRequestBytes=" + maxRequestBytes));
        }
        return queue.consume(queued, encoded);
    }

    @Override
    public boolean answersAtOnce() {
        return true;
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
