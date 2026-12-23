package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import io.opentelemetry.sdk.common.CompletableResultCode;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/// What the SDK exporters have in common: they submit to an input they borrow, and never stop it.
abstract class InputExporter<T> {

    private static final Duration FLUSH_TIMEOUT = Duration.ofSeconds(10);

    private final TelemetryInput<T> input;


    /// Held for reading while a batch is taken and submitted, so that a shutdown can wait for the
    /// submissions it did not refuse.
    private final ReadWriteLock submissions = new ReentrantReadWriteLock();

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
        submissions.readLock().lock();
        try {
            // The shutdown may have begun while this thread waited for the lock.
            return shutdown == null ? submitNow(snapshot) : CompletableResultCode.ofFailure();
        } finally {
            submissions.readLock().unlock();
        }
    }

    private CompletableResultCode submitNow(Supplier<T> snapshot) {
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
        return shutdown == null ? flushInput(new CompletableResultCode()) : CompletableResultCode.ofFailure();
    }

    /// Refuses further exports and waits for the ones before.
    public final synchronized CompletableResultCode shutdown() {
        var stopping = shutdown;
        if (stopping == null) {
            stopping = new CompletableResultCode();
            shutdown = stopping;
            flushInput(stopping);
        }
        return stopping;
    }

    /// Flushes what was submitted before this call.
    private CompletableResultCode flushInput(CompletableResultCode result) {
        Thread.ofVirtual().name("otlp4j-sdk-flush").start(() -> {
            submissions.writeLock().lock();
            submissions.writeLock().unlock();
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
