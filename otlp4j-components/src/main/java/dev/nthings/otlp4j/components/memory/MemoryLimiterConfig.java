package dev.nthings.otlp4j.components.memory;

import dev.nthings.otlp4j.core.component.ComponentConfig;
import java.time.Duration;

/// The configuration of the [MemoryLimiterProcessorFactory].
///
/// The limit is compared with the heap that survived the last garbage collection, which the JVM refreshes
/// only when it collects. Set it as a share of the maximum heap: the JVM may fill a large heap well past a
/// small limit before it collects, so such a limit is noticed late and stays exceeded until a later
/// collection.
///
/// @param checkInterval how often the heap is measured, positive
/// @param limitBytes    the retained heap from which payloads are refused, positive
/// @param retryAfter    the wait to ask of a refused client, positive
public record MemoryLimiterConfig(Duration checkInterval, long limitBytes, Duration retryAfter)
        implements ComponentConfig {

    /// Validates the components.
    public MemoryLimiterConfig {
        if (!checkInterval.isPositive()) {
            throw new IllegalArgumentException("checkInterval must be positive, got " + checkInterval);
        }
        if (limitBytes <= 0) {
            throw new IllegalArgumentException("limitBytes must be positive, got " + limitBytes);
        }
        if (!retryAfter.isPositive()) {
            throw new IllegalArgumentException("retryAfter must be positive, got " + retryAfter);
        }
    }

    /// Checks every second against 80% of the JVM's maximum heap, and asks for a wait of one second.
    public static MemoryLimiterConfig defaults() {
        return new MemoryLimiterConfig(
                Duration.ofSeconds(1), Runtime.getRuntime().maxMemory() / 5 * 4, Duration.ofSeconds(1));
    }
}
