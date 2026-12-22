package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.util.function.LongSupplier;

/// What the owner of a [QueuedExporter] observes about its queue: losses after admission, refusals
/// returned to the caller, what a persistent queue carries across a restart, and the live queue size.
/// The contracts module has no logging or metrics dependency, so the owner decides how each is logged and
/// counted.
///
/// An observer runs on a delivery worker or an admitting caller, so it must not block, and a failure it
/// throws is ignored: a broken instrument must not stop the queue from delivering what waits behind a
/// lost payload.
@FunctionalInterface
public interface QueueObserver {

    /// An observer that ignores everything.
    QueueObserver NONE = (items, reason) -> {};

    /// A loss after admission: a failed or partially rejected delivery, a payload evicted by
    /// `DROP_OLDEST` or discarded by `DROP_NEWEST`, a batch given up when redelivery ran out of time or
    /// was cut short by shutdown, one abandoned by a fatal worker error, or a payload that could not be
    /// read back from disk.
    ///
    /// @param items  the number of telemetry items lost
    /// @param reason a human-readable cause
    void lost(long items, String reason);

    /// A payload the queue refused and returned to the caller: the queue was full under `FAIL` or had
    /// stopped accepting, or the payload can never be queued. It is reported apart from a loss because
    /// the sender was told, whereas a loss is data the exporter had already acknowledged.
    ///
    /// @param items   the items in the refused payload
    /// @param refusal the rejection the caller received
    default void refused(long items, DeliveryResult.Rejected refusal) {}

    /// Payloads an earlier run left on disk, now queued again. Called when a persistent queue starts and
    /// finds any.
    ///
    /// @param items the number of telemetry items recovered
    default void recovered(long items) {}

    /// Payloads left on disk for the next start. Called when a persistent queue has shut down without
    /// having delivered everything.
    ///
    /// @param items the number of telemetry items kept
    default void kept(long items) {}

    /// Registers the live size of the queue: the bytes it has acknowledged and not finished with,
    /// whether waiting for a consumer or being delivered or redelivered. Called once when the queue
    /// starts; the returned registration is closed once it has drained.
    ///
    /// @param bytes the live size
    /// @return a registration to close when the queue stops
    default GatewayMetrics.Registration size(LongSupplier bytes) {
        return () -> {};
    }
}
