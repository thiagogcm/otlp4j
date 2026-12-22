package dev.nthings.otlp4j.components.memory;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import java.time.Duration;

/// The typed configuration for the memory limiter processor, modelled on the Collector's
/// `internal/memorylimiter/config.go`. The soft threshold is `limitBytes - spikeLimitBytes` and the
/// hard threshold is `limitBytes`, so the spike limit is the band between admitting-with-collection and
/// refusing, exactly the Collector's soft-equals-limit-minus-spike and hard-equals-limit model.
///
/// The thresholds are compared with the heap that survived the last garbage collection, which the JVM
/// refreshes only when it collects. Set them as a share of the maximum heap: the JVM may fill a large
/// heap well past a small limit before it collects, so such a limit is noticed late and stays exceeded
/// until a later collection.
///
/// @param checkInterval   how often the used-memory gauge is sampled, strictly positive
/// @param limitBytes      the hard limit in bytes, at or above which ingress is refused, strictly positive
/// @param spikeLimitBytes the spike band in bytes below the hard limit, non-negative and smaller than the limit
/// @param retryAfter      the retry-after hint on a hard-limit refusal, strictly positive
public record MemoryLimiterConfig(
        Duration checkInterval, long limitBytes, long spikeLimitBytes, Duration retryAfter)
        implements ComponentConfig {

    /// Validates the check interval, the limit, the spike band, and the retry-after hint against the
    /// same rules the Collector's `Validate` applies.
    public MemoryLimiterConfig {
        if (checkInterval == null || checkInterval.isZero() || checkInterval.isNegative()) {
            throw new IllegalArgumentException("checkInterval must be non-null and strictly positive");
        }
        if (limitBytes <= 0) {
            throw new IllegalArgumentException("limitBytes must be strictly positive, got " + limitBytes);
        }
        if (spikeLimitBytes < 0) {
            throw new IllegalArgumentException("spikeLimitBytes must be non-negative, got " + spikeLimitBytes);
        }
        if (spikeLimitBytes >= limitBytes) {
            throw new IllegalArgumentException(
                    "spikeLimitBytes must be smaller than limitBytes, got spike=" + spikeLimitBytes
                            + " limit=" + limitBytes);
        }
        if (retryAfter == null || retryAfter.isZero() || retryAfter.isNegative()) {
            throw new IllegalArgumentException("retryAfter must be non-null and strictly positive");
        }
    }

    /// The soft threshold in bytes, `limitBytes - spikeLimitBytes`, at or above which the limiter
    /// admits payloads while requesting a best-effort collection.
    ///
    /// @return the soft threshold in bytes
    public long softLimitBytes() {
        return limitBytes - spikeLimitBytes;
    }

    /// The hard threshold in bytes, `limitBytes`, at or above which the limiter refuses ingress.
    ///
    /// @return the hard threshold in bytes
    public long hardLimitBytes() {
        return limitBytes;
    }

    /// The default memory limiter configuration: a one second check interval, a hard limit of 80% of
    /// the JVM's maximum heap, a spike band of a quarter of that limit (a soft threshold of 60% of the
    /// heap), and a one second retry-after hint.
    ///
    /// @return the default configuration
    public static MemoryLimiterConfig defaults() {
        var limitBytes = Runtime.getRuntime().maxMemory() / 5 * 4;
        return new MemoryLimiterConfig(Duration.ofSeconds(1), limitBytes, limitBytes / 4, Duration.ofSeconds(1));
    }
}
