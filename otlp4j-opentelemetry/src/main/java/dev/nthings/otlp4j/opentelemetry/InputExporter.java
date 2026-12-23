package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import io.opentelemetry.sdk.common.CompletableResultCode;
import java.time.Duration;
import java.util.Objects;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/// What the SDK exporters have in common: they submit to an input they borrow, and never stop it.
abstract class InputExporter<T> {

    private static final Duration FLUSH_TIMEOUT = Duration.ofSeconds(10);

    private final TelemetryInput<T> input;
    private volatile @Nullable CompletableResultCode shutdown;

    InputExporter(TelemetryInput<T> input) {
        this.input = Objects.requireNonNull(input, "input");
    }

    /// Submits the batch `snapshot` takes of the SDK's data, unless it holds no items. A partial success is
    /// a success to the SDK, which must not send the batch again.
    final CompletableResultCode submit(Supplier<T> snapshot) {
        if (shutdown != null) {
            return CompletableResultCode.ofFailure();
        }
        var result = new CompletableResultCode();
        try {
            var batch = snapshot.get();
            if (input.signal().itemCount(batch) == 0) {
                return CompletableResultCode.ofSuccess();
            }
            input.submit(batch).whenComplete((delivery, failure) -> {
                if (failure != null) {
                    result.failExceptionally(failure);
                } else if (delivery instanceof DeliveryResult.Rejected rejected) {
                    result.failExceptionally(new IllegalStateException(rejected.message(), rejected.cause()));
                } else {
                    result.succeed();
                }
            });
        } catch (RuntimeException failure) {
            return result.failExceptionally(failure);
        }
        return result;
    }

    public final CompletableResultCode flush() {
        return shutdown == null ? flushInput() : CompletableResultCode.ofFailure();
    }

    /// Refuses further exports and waits for the ones before.
    public final synchronized CompletableResultCode shutdown() {
        var stopping = shutdown;
        if (stopping == null) {
            stopping = flushInput();
            shutdown = stopping;
        }
        return stopping;
    }

    private CompletableResultCode flushInput() {
        var result = new CompletableResultCode();
        Thread.ofVirtual().name("otlp4j-sdk-flush").start(() -> {
            try {
                var report = input.flush(FLUSH_TIMEOUT);
                if (report.isSuccess()) {
                    result.succeed();
                } else {
                    result.failExceptionally(new IllegalStateException(
                            "telemetry was lost: " + report, report.firstFailure()));
                }
            } catch (Throwable failure) {
                result.failExceptionally(failure);
            }
        });
        return result;
    }
}
