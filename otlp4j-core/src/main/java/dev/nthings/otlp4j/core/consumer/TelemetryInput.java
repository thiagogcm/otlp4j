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
public interface TelemetryInput<T> {

    SignalDescriptor<T> signal();

    /// Submits a batch without metadata or a deadline.
    default CompletionStage<DeliveryResult> submit(T data) {
        return submit(data, ConsumeContext.defaults());
    }

    CompletionStage<DeliveryResult> submit(T data, ConsumeContext context);

    /// Waits until the batches submitted before this call are delivered.
    ///
    /// @return the losses since the last report
    /// @throws RuntimeException when they were not delivered in time; the next flush returns their losses
    FlushReport flush(Duration timeout);
}
