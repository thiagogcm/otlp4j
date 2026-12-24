package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.core.telemetry.GatewayTracing;
import java.time.Clock;
import java.util.Objects;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/// What a factory gets to create a component with: the id it goes by, and where it reports its metrics and spans.
///
/// A gateway hands each registered component one context. An exporter that several signals use is created once for
/// each of them, always with that context, so its instances can share an object through [#shared].
public final class ComponentContext {

    private final ComponentId id;
    private final GatewayMetrics metrics;
    private final GatewayTracing tracing;
    private final Clock clock;
    private @Nullable Object shared;

    private ComponentContext(ComponentId id, GatewayMetrics metrics, GatewayTracing tracing, Clock clock) {
        this.id = Objects.requireNonNull(id, "id");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.tracing = Objects.requireNonNull(tracing, "tracing");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /// A context that reports nothing, on the system clock.
    public static ComponentContext of(ComponentId id) {
        return new ComponentContext(id, GatewayMetrics.noop(), GatewayTracing.noop(), Clock.systemUTC());
    }

    /// As [#of(ComponentId)], for an id in the `type[/name]` form.
    public static ComponentContext of(String id) {
        return of(ComponentId.parse(id));
    }

    /// The id the component is registered under.
    public ComponentId id() {
        return id;
    }

    /// Where the component reports its own health.
    public GatewayMetrics metrics() {
        return metrics;
    }

    /// Where it records the work on each request.
    public GatewayTracing tracing() {
        return tracing;
    }

    /// The time as the component sees it.
    public Clock clock() {
        return clock;
    }

    /// The object that everything created with this context shares, such as a connection. The first call creates it.
    /// Every call must ask for the same type, which holds because one factory gets the context.
    @SuppressWarnings("unchecked")
    public synchronized <S> S shared(Supplier<S> factory) {
        if (shared == null) {
            shared = Objects.requireNonNull(factory.get(), "the factory returned null");
        }
        return (S) shared;
    }

    /// A context that reports to `metrics` and shares nothing with this one.
    public ComponentContext withMetrics(GatewayMetrics metrics) {
        return new ComponentContext(id, metrics, tracing, clock);
    }

    /// A context that records its spans in `tracing` and shares nothing with this one.
    public ComponentContext withTracing(GatewayTracing tracing) {
        return new ComponentContext(id, metrics, tracing, clock);
    }

    /// A context on `clock` that shares nothing with this one.
    public ComponentContext withClock(Clock clock) {
        return new ComponentContext(id, metrics, tracing, clock);
    }

    @Override
    public String toString() {
        return "ComponentContext(" + id + ")";
    }
}
