package dev.nthings.otlp4j.core.policy;

import java.nio.file.Path;

/// Keeps what a delivery queue holds on disk instead of in memory, so that it survives the process and a
/// long outage does not fill the heap. The queue writes each payload to a file before it acknowledges it,
/// reads it back to deliver it, and on its next start delivers whatever an earlier run left.
///
/// Every queue has a subdirectory of its own under `directory`, named after its exporter and signal. A
/// queue finds its data again only under the same directory and exporter id, and two processes cannot use
/// one queue's subdirectory at the same time.
///
/// Delivery is at least once. A request whose delivery was not recorded before the process ended is
/// delivered again.
///
/// `fsync` decides what an acknowledgement survives. Without it a payload is handed to the operating
/// system, which keeps it when the process crashes or is killed, and loses recent payloads when the
/// machine does. With it a payload is on the storage device before it is acknowledged, at the price of
/// waiting for the device; concurrent senders share one wait.
///
/// @param directory the directory the queues keep their files under, created when missing
/// @param fsync     whether a payload reaches the storage device before it is acknowledged
public record PersistencePolicy(Path directory, boolean fsync) {

    /// Validates the directory.
    public PersistencePolicy {
        if (directory == null) {
            throw new IllegalArgumentException("directory must be non-null");
        }
    }

    /// Persistence under `directory` that survives the process but not the machine, which is the upstream
    /// Collector's default for its file storage.
    ///
    /// @param directory the directory the queues keep their files under
    /// @return the policy, without `fsync`
    public static PersistencePolicy in(Path directory) {
        return new PersistencePolicy(directory, false);
    }
}
