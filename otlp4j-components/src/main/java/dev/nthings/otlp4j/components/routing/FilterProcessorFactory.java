package dev.nthings.otlp4j.components.routing;

import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Processor;
import dev.nthings.otlp4j.core.component.ProcessorFactory;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;

/// The factory for the built-in filter, type `filter`. It decides each resource group of a payload on its
/// own, and forwards those it keeps with all their items. A payload it discards entirely counts as accepted.
///
/// Pipelines that share a source and each start with a filter route a stream by resource attribute or
/// client header.
public final class FilterProcessorFactory implements ProcessorFactory<FilterConfig> {

    /// The component type name.
    public static final String TYPE = "filter";

    /// Creates a filter factory.
    public FilterProcessorFactory() {}

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public FilterConfig defaultConfig() {
        return FilterConfig.defaults();
    }

    @Override
    public <T> Processor<T> create(
            CreateContext ctx, FilterConfig config, SignalDescriptor<T> signal, SignalConsumer<T> next) {
        return new FilterProcessor<>(ctx.id(), signal, config, next);
    }
}
