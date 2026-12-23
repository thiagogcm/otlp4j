package dev.nthings.otlp4j.core.component;

import dev.nthings.otlp4j.core.result.FlushReport;

/// A gateway component and its lifecycle. The defaults suit a component that holds no resources and no
/// telemetry.
///
/// The gateway calls these methods on virtual threads and never two at once on one component, so they may
/// block. It stops waiting when the time budget is spent. A start is then interrupted, while a flush or a
/// shutdown runs on to its end.
public interface Component {

    /// Brings the component live. It returns once the component can take telemetry.
    ///
    /// @throws Exception when the component cannot start
    default void start() throws Exception {}

    /// Delivers the telemetry the component held when it was called.
    ///
    /// @param budget how long the gateway waits
    /// @return what was lost after the component acknowledged it and has not been reported before
    /// @throws Exception when the telemetry could not be delivered in time
    default FlushReport flush(TimeBudget budget) throws Exception {
        return FlushReport.empty();
    }

    /// Finishes the work in flight and releases every resource. The gateway may call it on a component that
    /// was never started or whose start failed, and a second call has no effect.
    ///
    /// @param budget how long the gateway waits
    /// @throws Exception when telemetry was lost or a resource could not be released
    default void shutdown(TimeBudget budget) throws Exception {}
}
