package dev.nthings.otlp4j.transport.internal.queue;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.delivery.QueuedExporter;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.transport.internal.client.ExporterSettings;
import java.util.stream.Stream;

/// The delivery queue of an OTLP exporter: it acknowledges a payload once it is queued, merges it with
/// others waiting there, and redelivers it under the configured policy until the destination takes it.
public final class ExporterQueue {

    private ExporterQueue() {}

    /// Puts a queue under `policy` in front of `exporter`.
    ///
    /// @param ctx the context the exporter was created with
    public static <T extends SignalData> Exporter<T> inFrontOf(Exporter<T> exporter, ComponentContext ctx,
            Signal<T> signal, QueuePolicy policy, ExporterSettings settings) {
        var queue = new QueuedExporter<>(
                exporter, ctx, signal, withinOneRequest(policy, settings), ExportRequests.codec(signal));
        return new EncodingExporter<>(queue, settings, policy.batch() != null);
    }

    /// Limits the batches of `policy` to what one wire request can carry: the largest request of the
    /// exporter, and one set of forwarded header values.
    private static QueuePolicy withinOneRequest(QueuePolicy policy, ExporterSettings settings) {
        var batch = policy.batch();
        if (batch == null) {
            return policy;
        }
        var maxBytes = Math.min(batch.maxBytes(), settings.maxRequestBytes());
        var partition = Stream.concat(batch.metadataKeys().stream(), settings.forwardedHeaders().stream()).toList();
        return policy.withBatch(
                new BatchPolicy(Math.min(batch.minBytes(), maxBytes), maxBytes, batch.flushTimeout(), partition));
    }
}
