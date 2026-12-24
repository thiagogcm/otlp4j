package dev.nthings.otlp4j.components.routing;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Objects;

/// A processor that keeps or drops the resource groups of a payload, type `filter`. It decides each group on its own,
/// and forwards those it keeps with all their items. A payload it drops entirely counts as accepted.
///
/// Pipelines that share a source and each start with a filter route telemetry by resource attribute or client header:
///
/// ```java
/// gateway.traces("eu").from(in).via(ResourceFilter.keep(Match.resourceAttribute("region", "eu"))).to(frankfurt);
/// gateway.traces("us").from(in).via(ResourceFilter.keep(Match.resourceAttribute("region", "us"))).to(oregon);
/// ```
public final class ResourceFilter implements ProcessorFactory<SignalData> {

    private final Match kept;

    private ResourceFilter(Match kept) {
        this.kept = kept;
    }

    /// Keeps what `match` holds for, and drops the rest.
    public static ResourceFilter keep(Match match) {
        return new ResourceFilter(Objects.requireNonNull(match, "match"));
    }

    /// Drops what `match` holds for, and keeps the rest.
    public static ResourceFilter drop(Match match) {
        return new ResourceFilter(match.negate());
    }

    @Override
    public String type() {
        return "filter";
    }

    @Override
    public Processor<SignalData> create(
            ComponentContext ctx, Signal<SignalData> signal, Downstream<SignalData> next) {
        return new FilterProcessor<>(ctx, signal, kept, next);
    }
}
