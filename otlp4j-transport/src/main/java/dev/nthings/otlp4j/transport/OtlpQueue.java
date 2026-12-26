package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.delivery.QueuedExporter;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Objects;

/// Gives any exporter the queue an [OtlpExporter] has.
///
/// ```java
/// var archive = OtlpQueue.inFrontOf(ExporterFactory.of("archive", this::store));
/// ```
///
/// The queue acknowledges a payload once it holds it, merges what waits there, and has the exporter deliver it again
/// after a retryable failure. It holds payloads as encoded OTLP requests, in memory or, when its policy says so, on
/// disk, and decodes one again for each delivery in which the exporter reads its data. Each signal has a queue of its
/// own.
public final class OtlpQueue {

    private OtlpQueue() {}

    /// Puts a queue under [QueuePolicy#defaults] in front of `exporter`.
    public static ExporterFactory inFrontOf(ExporterFactory exporter) {
        return inFrontOf(exporter, QueuePolicy.defaults());
    }

    /// Puts a queue under `policy` in front of `exporter`.
    public static ExporterFactory inFrontOf(ExporterFactory exporter, QueuePolicy policy) {
        return new Queued(Objects.requireNonNull(exporter, "exporter"), Objects.requireNonNull(policy, "policy"));
    }

    private record Queued(ExporterFactory exporter, QueuePolicy policy) implements ExporterFactory {

        @Override
        public String type() {
            return exporter.type();
        }

        @Override
        public boolean supports(Signal<?> signal) {
            return exporter.supports(signal);
        }

        @Override
        public <T extends SignalData> Exporter<T> create(ComponentContext ctx, Signal<T> signal) {
            return new QueuedExporter<>(
                    exporter.create(ctx, signal), ctx, signal, policy, OtlpPayloadCodec.of(signal));
        }
    }
}
