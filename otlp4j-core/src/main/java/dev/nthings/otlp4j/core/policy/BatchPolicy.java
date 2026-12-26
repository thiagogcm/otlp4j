package dev.nthings.otlp4j.core.policy;

import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/// How a delivery queue merges the payloads waiting in it into larger requests. Sizes are in encoded bytes.
///
/// A batch is ready once it holds `minBytes` or has waited `flushTimeout`. While every worker is busy it goes
/// on growing up to `maxBytes`, so requests get larger when the destination is slower than the senders. A
/// `minBytes` of one never holds a payload back.
///
/// A payload above `maxBytes` is split. A single item above it cannot be, and is delivered alone.
///
/// @param minBytes     the size that makes a batch ready at once, at least one
/// @param maxBytes     the size merging does not exceed, at least `minBytes`
/// @param flushTimeout how long a batch below `minBytes` waits for more
/// @param metadataKeys the client headers that keep payloads apart: only payloads with equal values share a
///                     batch, and the batch is delivered with these headers alone
public record BatchPolicy(long minBytes, long maxBytes, Duration flushTimeout, Set<String> metadataKeys) {

    private static final long MIB = 1024 * 1024;
    private static final BatchPolicy DEFAULT = new BatchPolicy(MIB, 4 * MIB, Duration.ofMillis(200), Set.of());

    /// Rejects values out of range and turns the header names into lower case.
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
        Objects.requireNonNull(metadataKeys, "metadataKeys");
        metadataKeys = metadataKeys.stream()
                .map(key -> key.toLowerCase(Locale.ROOT))
                .collect(Collectors.toUnmodifiableSet());
    }

    /// Ready at 1 MiB or after 200 milliseconds, and at most 4 MiB, the request limit of a gRPC server that is
    /// not configured otherwise.
    public static BatchPolicy defaults() {
        return DEFAULT;
    }

    /// Sets both sizes, because one bounds the other.
    public BatchPolicy withBytes(long minBytes, long maxBytes) {
        return new BatchPolicy(minBytes, maxBytes, flushTimeout, metadataKeys);
    }

    public BatchPolicy withFlushTimeout(Duration flushTimeout) {
        return new BatchPolicy(minBytes, maxBytes, flushTimeout, metadataKeys);
    }

    /// Keeps payloads apart that differ in one of these client headers.
    public BatchPolicy withMetadataKeys(String... metadataKeys) {
        return new BatchPolicy(minBytes, maxBytes, flushTimeout, Set.copyOf(Arrays.asList(metadataKeys)));
    }
}
