package dev.nthings.otlp4j.core.consumer;

import java.util.List;

/// What accompanies a payload through the pipelines: the client's headers, a deadline, cancellation, and the trace it
/// belongs to.
public interface ConsumeContext {

    /// A context without headers or a deadline.
    static ConsumeContext defaults() {
        return of(ClientMetadata.empty(), Deadline.never());
    }

    /// A context that only its deadline cancels. [RequestContext#open] makes one its source can cancel too.
    static ConsumeContext of(ClientMetadata metadata, Deadline deadline) {
        return of(metadata, deadline, List.of());
    }

    /// A context that only its deadline cancels.
    ///
    /// @param origins the spans the payload comes from
    static ConsumeContext of(ClientMetadata metadata, Deadline deadline, List<TraceContext> origins) {
        return RequestContext.of(metadata, deadline, origins);
    }

    ClientMetadata metadata();

    Deadline deadline();

    /// The spans the payload comes from, to connect the span of the next step to: that of the request, several for a
    /// batch, or none when the gateway records no spans.
    List<TraceContext> origins();

    /// Whether nobody waits for the answer any more: the client went away or the deadline passed.
    boolean isCancelled();

    /// Runs `callback` when the request is cancelled, or at once when it already is.
    void onCancel(Runnable callback);
}
