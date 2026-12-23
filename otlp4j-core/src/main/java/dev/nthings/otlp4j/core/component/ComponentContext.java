package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import java.time.Clock;
import java.util.Objects;

/// What a gateway lends every component it creates.
///
/// @param metrics where the component reports its own health
/// @param tracing where it records the work on each request
/// @param clock   the time as the component sees it
public record ComponentContext(GatewayMetrics metrics, GatewayTracing tracing, Clock clock) {

    /// Rejects nulls.
    public ComponentContext {
        Objects.requireNonNull(metrics, "metrics");
        Objects.requireNonNull(tracing, "tracing");
        Objects.requireNonNull(clock, "clock");
    }

    /// A context without metrics or spans, on the system clock.
    public static ComponentContext defaults() {
        return new ComponentContext(GatewayMetrics.noop(), GatewayTracing.noop(), Clock.systemUTC());
    }

    public ComponentContext withMetrics(GatewayMetrics metrics) {
        return new ComponentContext(metrics, tracing, clock);
    }

    public ComponentContext withTracing(GatewayTracing tracing) {
        return new ComponentContext(metrics, tracing, clock);
    }

    public ComponentContext withClock(Clock clock) {
        return new ComponentContext(metrics, tracing, clock);
    }
}
