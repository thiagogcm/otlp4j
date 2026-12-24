package dev.nthings.otlp4j.core.policy;

import java.nio.file.Path;
import java.util.Objects;

/// Keeps the payloads of a delivery queue on disk instead of in memory, so that they survive the process and a
/// long outage does not fill the heap. On its next start the queue delivers what an earlier run left.
///
/// Delivery is at least once: a request whose delivery was not recorded before the process ended is delivered
/// again. Each queue has a subdirectory named after its exporter and signal, which one process at a time can use.
///
/// @param directory where the queues keep their files, created when missing
/// @param fsync     whether an acknowledged payload also survives a crash of the machine, at the price of
///                  waiting for the storage device; without it, it survives a crash of the process
public record PersistencePolicy(Path directory, boolean fsync) {

    /// Rejects nulls.
    public PersistencePolicy {
        Objects.requireNonNull(directory, "directory");
    }

    /// Persistence without `fsync`, the default of the Collector's file storage.
    public static PersistencePolicy in(Path directory) {
        return new PersistencePolicy(directory, false);
    }

    /// Also waits for the storage device before it acknowledges a payload, which then survives a crash of the machine.
    public PersistencePolicy withFsync() {
        return new PersistencePolicy(directory, true);
    }
}
