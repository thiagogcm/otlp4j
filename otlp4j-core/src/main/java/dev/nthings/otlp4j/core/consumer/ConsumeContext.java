package dev.nthings.otlp4j.core.consumer;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/// What accompanies a payload through the pipelines. A request that nobody waits for any more is cancelled by
/// interrupting the thread that carries it.
///
/// @param metadata the client's headers
/// @param deadline when the answer is due
/// @param origins  the spans the payload comes from, to connect the span of the next step to: that of the request,
///                 several for a batch, or none when the gateway records no spans
public record ConsumeContext(ClientMetadata metadata, Deadline deadline, List<TraceContext> origins) {

    private static final ConsumeContext DEFAULTS = of(ClientMetadata.empty(), Deadline.never());

    /// Rejects nulls and copies the origins.
    public ConsumeContext {
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(deadline, "deadline");
        origins = List.copyOf(origins);
    }

    /// A context without headers or a deadline.
    public static ConsumeContext defaults() {
        return DEFAULTS;
    }

    /// A context without origins.
    public static ConsumeContext of(ClientMetadata metadata, Deadline deadline) {
        return new ConsumeContext(metadata, deadline, List.of());
    }

    /// A context without headers whose answer is due `timeout` from now.
    public static ConsumeContext within(Duration timeout) {
        return of(ClientMetadata.empty(), Deadline.after(timeout, Clock.systemUTC()));
    }

    /// This context with the answer due `timeout` from now.
    public ConsumeContext withTimeout(Duration timeout) {
        return new ConsumeContext(metadata, Deadline.after(timeout, Clock.systemUTC()), origins);
    }
}
