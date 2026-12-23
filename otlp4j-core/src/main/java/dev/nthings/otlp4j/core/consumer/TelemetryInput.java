package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.time.Duration;
import java.util.concurrent.CompletionStage;

/// Takes the telemetry of one signal from the application itself.
///
/// The input has no queue. A submission is answered by the next component that takes responsibility for
/// it: by the destination when the path to it is direct, or by a queue on the way as soon as it holds the
/// batch. What fails after that is reported by [#flush].
///
/// @param <T> the signal's domain batch type
public interface TelemetryInput<T> {

    /// @return the signal accepted by this input
    SignalDescriptor<T> signal();

    /// Submits a batch with [ConsumeContext#defaults()].
    ///
    /// @param data the batch
    /// @return a stage completing with the result
    default CompletionStage<DeliveryResult> submit(T data) {
        return submit(data, ConsumeContext.defaults());
    }

    /// Submits a batch.
    ///
    /// @param data    the batch
    /// @param context the context the graph's consumers receive
    /// @return a stage completing with the result
    CompletionStage<DeliveryResult> submit(T data, ConsumeContext context);

    /// Waits until the batches submitted before this call are delivered.
    ///
    /// @param timeout how long to wait
    /// @return the losses since the last report
    /// @throws RuntimeException when they were not delivered in time; no loss goes unreported, the next
    ///                          flush returns it
    FlushReport flush(Duration timeout);
}
