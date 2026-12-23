package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import java.time.Clock;
import java.util.Objects;

/// What a gateway lends every component it creates.
///
/// @param metrics where the component reports its own health
/// @param clock   the time as the component sees it
public record ComponentContext(GatewayMetrics metrics, Clock clock) {

    /// Rejects nulls.
    public ComponentContext {
        Objects.requireNonNull(metrics, "metrics");
        Objects.requireNonNull(clock, "clock");
    }

    /// @return a context without metrics, on the system clock
    public static ComponentContext defaults() {
        return new ComponentContext(GatewayMetrics.noop(), Clock.systemUTC());
    }
}
