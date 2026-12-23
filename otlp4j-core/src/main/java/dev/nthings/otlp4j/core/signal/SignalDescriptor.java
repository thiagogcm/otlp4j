package dev.nthings.otlp4j.core.signal;

import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.TracesData;
import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

/// One of the four OTLP signals, typed by its domain batch, with the operations that work on any batch.
/// The four constants are the only instances, so descriptors compare by identity.
///
/// @param <T> the domain batch type this signal identifies
public final class SignalDescriptor<T> {

    /// Traces, carrying `TracesData`.
    public static final SignalDescriptor<TracesData> TRACES = of(
            "traces", TracesData.class, TracesData::resourceSpans, TracesData::new,
            TracesData.ResourceSpans::resource, TracesData::spanCount, TracesData::filterResources,
            BatchSplitter::traces);

    /// Metrics, carrying `MetricsData`.
    public static final SignalDescriptor<MetricsData> METRICS = of(
            "metrics", MetricsData.class, MetricsData::resourceMetrics, MetricsData::new,
            MetricsData.ResourceMetrics::resource, MetricsData::dataPointCount, MetricsData::filterResources,
            BatchSplitter::metrics);

    /// Logs, carrying `LogsData`.
    public static final SignalDescriptor<LogsData> LOGS = of(
            "logs", LogsData.class, LogsData::resourceLogs, LogsData::new,
            LogsData.ResourceLogs::resource, LogsData::logRecordCount, LogsData::filterResources,
            BatchSplitter::logs);

    /// Profiles, carrying `ProfilesData`.
    public static final SignalDescriptor<ProfilesData> PROFILES = of(
            "profiles", ProfilesData.class, ProfilesData::resourceProfiles, ProfilesData::new,
            ProfilesData.ResourceProfiles::resource, ProfilesData::profileCount, ProfilesData::filterResources,
            BatchSplitter::profiles);

    private static final List<SignalDescriptor<?>> VALUES = List.of(TRACES, METRICS, LOGS, PROFILES);

    /// Cuts a batch that holds more than `maxItems` items.
    @FunctionalInterface
    private interface Splitter<T> {
        List<T> split(T batch, long maxItems);
    }

    private final String signalName;
    private final Class<T> batchType;
    private final Function<List<T>, T> merger;
    private final Function<T, RoutingMetadata> routing;
    private final ToLongFunction<T> itemCounter;
    private final BiFunction<T, Predicate<? super Resource>, T> resourceFilter;
    private final Splitter<T> splitter;

    private SignalDescriptor(
            String signalName, Class<T> batchType, Function<List<T>, T> merger,
            Function<T, RoutingMetadata> routing, ToLongFunction<T> itemCounter,
            BiFunction<T, Predicate<? super Resource>, T> resourceFilter, Splitter<T> splitter) {
        this.signalName = signalName;
        this.batchType = batchType;
        this.merger = merger;
        this.routing = routing;
        this.itemCounter = itemCounter;
        this.resourceFilter = resourceFilter;
        this.splitter = splitter;
    }

    /// @param <G> the type of the batch's resource groups
    private static <T, G> SignalDescriptor<T> of(
            String signalName, Class<T> batchType, Function<T, List<G>> groups, Function<List<G>, T> batch,
            Function<G, Resource> resource, ToLongFunction<T> itemCounter,
            BiFunction<T, Predicate<? super Resource>, T> resourceFilter, Splitter<T> splitter) {
        return new SignalDescriptor<>(
                signalName, batchType,
                batches -> batch.apply(batches.stream().flatMap(each -> groups.apply(each).stream()).toList()),
                each -> RoutingMetadata.of(
                        groups.apply(each).stream().map(group -> resource.apply(group).attributes()).toList()),
                itemCounter, resourceFilter, splitter);
    }

    /// The lowercase signal name (`traces`/`metrics`/`logs`/`profiles`), for logs and diagnostics.
    ///
    /// @return the signal name
    public String signalName() {
        return signalName;
    }

    /// The domain batch type this signal identifies.
    ///
    /// @return the batch class
    public Class<T> batchType() {
        return batchType;
    }

    /// Concatenates the resource groups of `batches`, in order.
    ///
    /// @param batches the batches to merge
    /// @return the merged batch
    public T merge(List<T> batches) {
        return merger.apply(batches);
    }

    /// Cuts a batch into batches of at most `maxItems` items (spans, data points, log records, or
    /// profiles), in wire order. Every part keeps the resource and scope of its items. A batch within the
    /// cap is returned as it is.
    ///
    /// @param batch    the batch to cut
    /// @param maxItems the most items per part, at least one
    /// @return the parts, which together hold every item of `batch`
    public List<T> split(T batch, long maxItems) {
        if (maxItems <= 0) {
            throw new IllegalArgumentException("maxItems must be positive, was " + maxItems);
        }
        return itemCount(batch) <= maxItems ? List.of(batch) : splitter.split(batch, maxItems);
    }

    /// The number of items (spans, data points, log records, or profiles) in a batch.
    ///
    /// @param batch the batch to count
    /// @return the item count
    public long itemCount(T batch) {
        return itemCounter.applyAsLong(batch);
    }

    /// The routing metadata of a batch, with one entry per resource group. It reads no items.
    ///
    /// @param batch the domain batch
    /// @return the routing metadata, in wire order
    public RoutingMetadata routingMetadata(T batch) {
        return routing.apply(Objects.requireNonNull(batch, "batch"));
    }

    /// Returns `batch` with only the resource groups whose resource `keep` accepts, or the same instance
    /// when it accepts them all.
    ///
    /// @param batch the batch to select from
    /// @param keep  the test a resource must pass for its group to stay
    /// @return the batch holding the accepted resource groups
    public T filterResources(T batch, Predicate<? super Resource> keep) {
        return resourceFilter.apply(batch, keep);
    }

    /// The four signal descriptors, in wire order (traces, metrics, logs, profiles).
    ///
    /// @return the immutable list of descriptors
    public static List<SignalDescriptor<?>> values() {
        return VALUES;
    }

    @Override
    public String toString() {
        return signalName;
    }
}
