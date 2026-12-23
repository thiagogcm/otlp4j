package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.function.LongSupplier;

/// Learns what happens in the queue of a [QueuedExporter], to log and count it. It runs on the threads of the
/// queue, so it must not block. The queue ignores what it throws.
@FunctionalInterface
public interface QueueObserver {

    QueueObserver NONE = (items, reason) -> {};

    /// Telemetry was lost after the queue had acknowledged it.
    ///
    /// @param items  the number of items lost
    /// @param reason why, for people
    void lost(long items, String reason);

    /// The queue refused a payload. Nothing is lost yet, because the sender was told.
    ///
    /// @param refusal the answer the sender received
    default void refused(long items, DeliveryResult.Rejected refusal) {}

    /// A queue on disk has started and found `items` items of an earlier run.
    default void recovered(long items) {}

    /// A queue on disk has shut down and left `items` items for the next start.
    default void kept(long items) {}

    /// The queue has started. The registration is closed when it has stopped.
    ///
    /// @param bytes reads how much the queue holds
    default GatewayMetrics.Registration size(LongSupplier bytes) {
        return () -> {};
    }
}
