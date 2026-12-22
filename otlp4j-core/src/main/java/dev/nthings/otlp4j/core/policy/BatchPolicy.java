package dev.nthings.otlp4j.core.policy;

import java.time.Duration;
import java.util.List;
import java.util.Locale;

/// How a delivery queue merges the payloads waiting in it into larger requests. Sizes are in bytes of
/// the payload's encoding, as the queue's sizer weighs them.
///
/// A batch becomes ready for a consumer once it holds `minBytes` or has waited `flushTimeout`. While no
/// consumer is free to take it, it keeps accepting payloads up to `maxBytes`, so requests grow when the
/// destination is slower than the senders. A `minBytes` of one never holds a payload back: payloads
/// merge only while every consumer is busy.
///
/// A payload above `maxBytes` is split into parts within it. A single item that exceeds `maxBytes` on
/// its own cannot be split and is delivered alone, leaving the decision to the destination.
///
/// `metadataKeys` names the client headers that keep payloads apart: only payloads whose values for
/// those headers are equal share a batch, and the batch is delivered with those headers alone, since
/// they are what its senders have in common. Header names are case-insensitive and held in lower case.
///
/// @param minBytes     the batch size that makes a batch ready at once, at least one
/// @param maxBytes     the batch size that is not exceeded by merging, at least `minBytes`
/// @param flushTimeout how long a batch below `minBytes` waits for more, positive
/// @param metadataKeys the client headers a batch is partitioned by and delivered with, possibly empty
public record BatchPolicy(long minBytes, long maxBytes, Duration flushTimeout, List<String> metadataKeys) {

    private static final long MIB = 1024 * 1024;
    private static final BatchPolicy DEFAULT = new BatchPolicy(MIB, 4 * MIB, Duration.ofMillis(200), List.of());

    /// Validates the sizes and timeout and normalizes the metadata keys.
    public BatchPolicy {
        if (minBytes < 1) {
            throw new IllegalArgumentException("minBytes must be >= 1, got " + minBytes);
        }
        if (maxBytes < minBytes) {
            throw new IllegalArgumentException("maxBytes must be >= minBytes, got " + maxBytes + " < " + minBytes);
        }
        if (flushTimeout == null || flushTimeout.isNegative() || flushTimeout.isZero()) {
            throw new IllegalArgumentException("flushTimeout must be positive, got " + flushTimeout);
        }
        if (metadataKeys == null) {
            throw new IllegalArgumentException("metadataKeys must be non-null; use List.of()");
        }
        metadataKeys = metadataKeys.stream().map(key -> key.toLowerCase(Locale.ROOT)).distinct().toList();
    }

    /// The default batching: ready at 1 MiB or after 200 milliseconds, at most 4 MiB, which is the
    /// request limit a gRPC server applies unless configured otherwise, and no partitioning.
    ///
    /// @return the default batch policy
    public static BatchPolicy defaults() {
        return DEFAULT;
    }
}
