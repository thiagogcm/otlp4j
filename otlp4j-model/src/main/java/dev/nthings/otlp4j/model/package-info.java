/// The four signals of OTLP as immutable records, independent of the generated protobuf classes.
///
/// A batch ([TracesData], [MetricsData], [LogsData] or [ProfilesData]) groups its items by resource and scope. Its
/// `map…` and `filter…` operations keep the grouping, and return the same instance when nothing changes.
///
/// Records with many fields have a `builder()`, whose fields start empty or zero, and a `toBuilder()` to copy one with
/// changes. Trace, span and profile ids are lowercase hex strings, empty when absent. A malformed id fails when the
/// record is created, not later when it is exported.
@NullMarked
package dev.nthings.otlp4j.model;

import org.jspecify.annotations.NullMarked;
