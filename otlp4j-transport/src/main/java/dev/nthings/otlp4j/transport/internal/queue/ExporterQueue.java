package dev.nthings.otlp4j.transport.internal.queue;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.delivery.QueuedExporter;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.transport.internal.client.ExportHeaders;
import dev.nthings.otlp4j.transport.internal.client.ExporterSettings;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/// The delivery queue of an exporter: it acknowledges a payload once it is queued, merges it with others
/// waiting there, and redelivers it under the configured policy until the destination takes it. It holds
/// each payload as an encoded OTLP request.
public final class ExporterQueue {

    private ExporterQueue() {}

    /// Puts a queue under `policy` in front of an exporter of any kind, which is given the whole context of a payload.
    ///
    /// @param ctx the context the exporter was created with
    public static <T extends SignalData> Exporter<T> inFrontOf(
            Exporter<T> exporter, ComponentContext ctx, Signal<T> signal, QueuePolicy policy) {
        var queue = new QueuedExporter<>(exporter, ctx, signal, policy, ExportRequests.codec(signal));
        return new EncodingExporter<>(queue, UnaryOperator.identity(), Long.MAX_VALUE, policy.batch() != null);
    }

    /// Puts a queue under `policy` in front of an OTLP exporter.
    ///
    /// The queue never holds a client header that has no use in it. One that batches keeps the headers it
    /// partitions by, and one that does not is given only the headers to forward, so a sender's credentials do
    /// not wait in it with the telemetry.
    ///
    /// @param ctx the context the exporter was created with
    public static <T extends SignalData> Exporter<T> inFrontOf(Exporter<T> exporter, ComponentContext ctx,
            Signal<T> signal, QueuePolicy policy, ExporterSettings settings) {
        var queue = new QueuedExporter<>(
                exporter, ctx, signal, withinOneRequest(policy, settings), ExportRequests.codec(signal));
        var batches = policy.batch() != null;
        return new EncodingExporter<>(queue, context -> checked(context, settings.forwardedHeaders(), batches),
                settings.maxRequestBytes(), batches);
    }

    /// The part of `context` to queue.
    ///
    /// @throws IllegalArgumentException when a header to forward cannot be sent
    private static ConsumeContext checked(ConsumeContext context, Set<String> forwardedHeaders, boolean batches) {
        var forwarded = ExportHeaders.forwarded(forwardedHeaders, context.metadata());
        if (batches) {
            return context;
        }
        var metadata = forwarded.isEmpty() ? ClientMetadata.empty() : new ClientMetadata(forwarded);
        return new ConsumeContext(metadata, context.deadline(), context.origins());
    }

    /// Limits the batches of `policy` to what one wire request can carry: the largest request of the
    /// exporter, and one set of forwarded header values.
    private static QueuePolicy withinOneRequest(QueuePolicy policy, ExporterSettings settings) {
        var batch = policy.batch();
        if (batch == null) {
            return policy;
        }
        var maxBytes = Math.min(batch.maxBytes(), settings.maxRequestBytes());
        var partition = Stream.concat(batch.metadataKeys().stream(), settings.forwardedHeaders().stream())
                .collect(Collectors.toUnmodifiableSet());
        return policy.withBatch(
                new BatchPolicy(Math.min(batch.minBytes(), maxBytes), maxBytes, batch.flushTimeout(), partition));
    }
}
