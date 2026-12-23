/// The four signals of OTLP as immutable records.
///
/// A batch (`TracesData`, `MetricsData`, `LogsData`, `ProfilesData`) keeps the grouping of its items by resource
/// and scope. Its `map…` and `filter…` operations keep the grouping too, and return the same instance when
/// nothing changes.
@NullMarked
package dev.nthings.otlp4j.model;

import org.jspecify.annotations.NullMarked;
