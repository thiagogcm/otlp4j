package dev.nthings.otlp4j.core.consumer;

/// What accompanies a payload through the pipelines: the client's headers, a deadline and cancellation.
public interface ConsumeContext {

    /// A context without headers or a deadline.
    static ConsumeContext defaults() {
        return RequestContext.of(ClientMetadata.empty(), Deadline.never());
    }

    /// A context that only its deadline cancels. [RequestContext#open] makes one its source can cancel too.
    static ConsumeContext of(ClientMetadata metadata, Deadline deadline) {
        return RequestContext.of(metadata, deadline);
    }

    ClientMetadata metadata();

    Deadline deadline();

    /// Whether nobody waits for the answer any more: the client went away or the deadline passed.
    boolean isCancelled();

    /// Runs `callback` when the request is cancelled, or at once when it already is.
    void onCancel(Runnable callback);
}
