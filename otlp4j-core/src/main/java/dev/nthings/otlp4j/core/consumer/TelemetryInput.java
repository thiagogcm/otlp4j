package dev.nthings.otlp4j.core.consumer;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.time.Duration;

/// Takes the telemetry of one signal from the application itself.
///
/// The input has no queue. A submission is answered by the next component that takes responsibility for
/// it: by the destination when the path to it is direct, or by a queue on the way as soon as it holds the
/// batch. What fails after that is reported by [#flush].
public interface TelemetryInput<T extends SignalData> {

    Signal<T> signal();

    /// Submits a batch without metadata or a deadline.
    default DeliveryResult submit(T data) throws InterruptedException {
        return submit(data, ConsumeContext.defaults());
    }

    /// Submits a batch and waits for the answer.
    ///
    /// @throws InterruptedException when the thread was interrupted before there was an answer
    DeliveryResult submit(T data, ConsumeContext context) throws InterruptedException;

    /// Waits until the batches submitted before this call are delivered.
    ///
    /// @return the losses since the last report
    /// @throws RuntimeException when they were not delivered in time; the next flush returns their losses
    FlushReport flush(Duration timeout);
}
