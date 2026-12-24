package dev.nthings.otlp4j.model;

/// A batch of telemetry of one signal. A `switch` over the four types needs no `default`:
///
/// ```java
/// var summary = switch (batch) {
///     case TracesData traces -> traces.spanCount() + " spans";
///     case MetricsData metrics -> metrics.dataPointCount() + " data points";
///     case LogsData logs -> logs.logRecordCount() + " log records";
///     case ProfilesData profiles -> profiles.profileCount() + " profiles";
/// };
/// ```
public sealed interface SignalData permits TracesData, MetricsData, LogsData, ProfilesData {

    /// The number of spans, data points, log records or profiles.
    long itemCount();

    /// Whether the batch has no items. It may still have resource groups.
    default boolean isEmpty() {
        return itemCount() == 0;
    }
}
