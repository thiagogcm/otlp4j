package dev.nthings.otlp4j.transport.internal.queue;

import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.delivery.QueuedExporter;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.util.stream.Stream;

/// The delivery queue of an OTLP exporter: it acknowledges a payload once it is queued, merges it with
/// others waiting there, and redelivers it under the configured policy until the destination takes it.
public final class ExporterQueue {

    private ExporterQueue() {}

    /// Puts a queue under `policy` in front of `exporter`.
    ///
    /// @param id the exporter's component id
    public static <T> Exporter<T> inFrontOf(Exporter<T> exporter, DeliveryQueuePolicy policy, ComponentId id,
            SignalDescriptor<T> signal, OtlpExporterConfig config, GatewayMetrics telemetry) {
        var provenance = new Provenance(id, ComponentKind.EXPORTER, signal);
        var events = new QueueEvents(id, signal, telemetry);
        var queue = new QueuedExporter<>(
                exporter, withinOneRequest(policy, config), config.redelivery(), ExportRequests::size,
                ExportRequests.codec(signal), provenance, events);
        return new EncodingExporter<>(queue, provenance, config, policy.batch() != null, events);
    }

    /// Limits the batches of `policy` to what one wire request can carry: the largest request of the
    /// exporter, and one set of forwarded header values.
    private static DeliveryQueuePolicy withinOneRequest(DeliveryQueuePolicy policy, OtlpExporterConfig config) {
        var batch = policy.batch();
        if (batch == null) {
            return policy;
        }
        var maxBytes = Math.min(batch.maxBytes(), config.maxRequestBytes());
        var partition = Stream.concat(batch.metadataKeys().stream(), config.forwardedHeaders().stream()).toList();
        return new DeliveryQueuePolicy(policy.capacityBytes(), policy.numConsumers(), policy.overflow(),
                new BatchPolicy(Math.min(batch.minBytes(), maxBytes), maxBytes, batch.flushTimeout(), partition),
                policy.persistence());
    }
}
