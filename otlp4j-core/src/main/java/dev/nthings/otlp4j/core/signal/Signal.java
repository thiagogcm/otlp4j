package dev.nthings.otlp4j.core.signal;

import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.TracesData;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;

/// One of the four OTLP signals, typed by its batch, with the operations that work on any batch. The four constants
/// are the only instances, so signals compare by identity.
///
/// @param <T> the batch type of the signal
public final class Signal<T extends SignalData> {

    /// Traces, carrying [TracesData].
    public static final Signal<TracesData> TRACES = of(
            "traces", TracesData.class, TracesData::resourceSpans, TracesData::new,
            TracesData.ResourceSpans::resource, TracesData::filterResources, BatchSplitter::traces);

    /// Metrics, carrying [MetricsData].
    public static final Signal<MetricsData> METRICS = of(
            "metrics", MetricsData.class, MetricsData::resourceMetrics, MetricsData::new,
            MetricsData.ResourceMetrics::resource, MetricsData::filterResources, BatchSplitter::metrics);

    /// Logs, carrying [LogsData].
    public static final Signal<LogsData> LOGS = of(
            "logs", LogsData.class, LogsData::resourceLogs, LogsData::new,
            LogsData.ResourceLogs::resource, LogsData::filterResources, BatchSplitter::logs);

    /// Profiles, carrying [ProfilesData].
    public static final Signal<ProfilesData> PROFILES = of(
            "profiles", ProfilesData.class, ProfilesData::resourceProfiles, ProfilesData::new,
            ProfilesData.ResourceProfiles::resource, ProfilesData::filterResources, BatchSplitter::profiles);

    private static final List<Signal<?>> VALUES = List.of(TRACES, METRICS, LOGS, PROFILES);

    /// Cuts a batch that holds more than `maxItems` items.
    @FunctionalInterface
    private interface Splitter<T> {
        List<T> split(T batch, long maxItems);
    }

    private final String name;
    private final Class<T> batchType;
    private final Function<List<T>, T> merger;
    private final Function<T, List<Attributes>> resourceAttributes;
    private final BiFunction<T, Predicate<? super Resource>, T> resourceFilter;
    private final Splitter<T> splitter;

    private Signal(
            String name, Class<T> batchType, Function<List<T>, T> merger,
            Function<T, List<Attributes>> resourceAttributes,
            BiFunction<T, Predicate<? super Resource>, T> resourceFilter, Splitter<T> splitter) {
        this.name = name;
        this.batchType = batchType;
        this.merger = merger;
        this.resourceAttributes = resourceAttributes;
        this.resourceFilter = resourceFilter;
        this.splitter = splitter;
    }

    private static <T extends SignalData, G> Signal<T> of(
            String name, Class<T> batchType, Function<T, List<G>> groups, Function<List<G>, T> batch,
            Function<G, Resource> resource,
            BiFunction<T, Predicate<? super Resource>, T> resourceFilter, Splitter<T> splitter) {
        return new Signal<>(
                name, batchType,
                batches -> batch.apply(batches.stream().flatMap(each -> groups.apply(each).stream()).toList()),
                each -> groups.apply(each).stream().map(group -> resource.apply(group).attributes()).toList(),
                resourceFilter, splitter);
    }

    /// The signal of a batch.
    @SuppressWarnings("unchecked")
    public static <T extends SignalData> Signal<T> of(T batch) {
        // Every batch type belongs to one signal, so the signal found is that of T.
        return (Signal<T>) switch (batch) {
            case TracesData _ -> TRACES;
            case MetricsData _ -> METRICS;
            case LogsData _ -> LOGS;
            case ProfilesData _ -> PROFILES;
        };
    }

    /// The four signals: traces, metrics, logs, profiles.
    public static List<Signal<?>> values() {
        return VALUES;
    }

    /// The name in lower case: `traces`, `metrics`, `logs` or `profiles`.
    public String name() {
        return name;
    }

    public Class<T> batchType() {
        return batchType;
    }

    /// Concatenates the resource groups of `batches`, in order.
    public T merge(List<T> batches) {
        return merger.apply(batches);
    }

    /// Cuts a batch into parts of at most `maxItems` items, in order. Every part keeps the resource and scope
    /// of its items. A batch within the limit is returned as it is.
    public List<T> split(T batch, long maxItems) {
        if (maxItems <= 0) {
            throw new IllegalArgumentException("maxItems must be positive, was " + maxItems);
        }
        return batch.itemCount() <= maxItems ? List.of(batch) : splitter.split(batch, maxItems);
    }

    /// The attributes of the resource of each resource group of a batch, in order.
    public List<Attributes> resourceAttributes(T batch) {
        return resourceAttributes.apply(batch);
    }

    /// The batch with only the resource groups `keep` accepts, or the same instance when it accepts them all.
    public T filterResources(T batch, Predicate<? super Resource> keep) {
        return resourceFilter.apply(batch, keep);
    }

    @Override
    public String toString() {
        return name;
    }
}
