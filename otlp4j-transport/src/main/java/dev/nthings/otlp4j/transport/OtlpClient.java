package dev.nthings.otlp4j.transport;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.transport.internal.client.ExportClient;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeoutException;

/// A connection to an OTLP endpoint, for an application that exports without a pipeline. [OtlpExporter#open] returns
/// one, and whoever opened it closes it.
///
/// ```java
/// try (var client = OtlpExporter.grpc("http://collector:4317").open()) {
///     var result = client.export(batch);
/// }
/// ```
///
/// An export waits for the answer of the endpoint. It is never queued, so the caller decides what to do about a
/// failure. A client serves any number of threads.
public final class OtlpClient implements AutoCloseable {

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final ExportClient client;

    OtlpClient(ExportClient client) {
        this.client = client;
    }

    /// Exports `batch` within the timeout of the exporter.
    ///
    /// @return what became of the batch. A failure is a rejection that says whether sending it again can help
    /// @throws InterruptedException when the thread was interrupted, which abandons the export
    public DeliveryResult export(SignalData batch) throws InterruptedException {
        return export(ConsumeContext.defaults(), Payload.of(batch));
    }

    /// Exports `payload` within the deadline of `context`, or the timeout of the exporter when that is shorter.
    ///
    /// @param context also has the client headers that [OtlpExporter#withForwardedHeaders] passes on
    /// @return what became of the payload. A failure is a rejection that says whether sending it again can help
    /// @throws InterruptedException when the thread was interrupted, which abandons the export
    public DeliveryResult export(ConsumeContext context, Payload<?> payload) throws InterruptedException {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(payload, "payload");
        return client.export(context, payload);
    }

    /// Waits for the exports in flight. Each has its own outcome.
    ///
    /// @throws TimeoutException when they outlast `timeout`; they go on
    public void flush(Duration timeout) throws InterruptedException, TimeoutException {
        client.flush(TimeBudget.of(timeout));
    }

    /// Refuses further exports, waits for the ones in flight, and closes the connections.
    ///
    /// @throws TimeoutException when exports outlast `timeout`; they end with a retryable result
    public void shutdown(Duration timeout) throws InterruptedException, TimeoutException {
        client.shutdown(TimeBudget.of(timeout));
    }

    /// Shuts down within ten seconds.
    @Override
    public void close() {
        Closing.within(CLOSE_TIMEOUT, this::shutdown);
    }
}
