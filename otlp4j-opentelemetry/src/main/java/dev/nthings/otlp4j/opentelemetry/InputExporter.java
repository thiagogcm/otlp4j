package dev.nthings.otlp4j.opentelemetry;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.TelemetryInput;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.SignalData;
import io.opentelemetry.sdk.common.CompletableResultCode;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/// What the SDK exporters have in common: they submit to an input they borrow, and never stop it.
abstract class InputExporter<T extends SignalData> {

    private static final Duration FLUSH_TIMEOUT = Duration.ofSeconds(10);

    private final TelemetryInput<T> input;

    /// The submissions under way, for a flush and the shutdown to wait for. The SDK's threads must not wait for a
    /// delivery, so each runs on a thread of its own.
    private final Set<CompletableResultCode> submissions = ConcurrentHashMap.newKeySet();

    private @Nullable CompletableResultCode shutdown;

    InputExporter(TelemetryInput<T> input) {
        this.input = Objects.requireNonNull(input, "input");
    }

    /// Submits the batch `snapshot` takes of the SDK's data, unless it holds no items. The SDK may reuse its data once
    /// this method returns. A partial success is a success to the SDK, which must not send the batch again.
    final CompletableResultCode submit(Supplier<T> snapshot) {
        var result = new CompletableResultCode();
        synchronized (this) {
            if (shutdown != null) {
                return CompletableResultCode.ofFailure();
            }
            submissions.add(result);
        }
        result.whenComplete(() -> submissions.remove(result));
        try {
            var batch = snapshot.get();
            if (batch.isEmpty()) {
                return result.succeed();
            }
            Thread.ofVirtual().name("otlp4j-sdk-export").start(() -> deliver(batch, result));
        } catch (RuntimeException failure) {
            return result.failExceptionally(failure);
        }
        return result;
    }

    private void deliver(T batch, CompletableResultCode result) {
        try {
            if (input.submit(batch) instanceof DeliveryResult.Rejected rejected) {
                result.failExceptionally(new IllegalStateException(rejected.message(), rejected.cause()));
            } else {
                result.succeed();
            }
        } catch (Throwable failure) {
            result.failExceptionally(failure);
        }
    }

    public final synchronized CompletableResultCode flush() {
        return shutdown == null ? flushInput(new CompletableResultCode()) : CompletableResultCode.ofFailure();
    }

    /// Refuses further exports and waits for the ones before.
    public final synchronized CompletableResultCode shutdown() {
        if (shutdown == null) {
            shutdown = new CompletableResultCode();
            flushInput(shutdown);
        }
        return shutdown;
    }

    /// Flushes what was submitted before this call.
    private CompletableResultCode flushInput(CompletableResultCode result) {
        var before = CompletableResultCode.ofAll(List.copyOf(submissions));
        Thread.ofVirtual().name("otlp4j-sdk-flush").start(() -> {
            var budget = TimeBudget.of(FLUSH_TIMEOUT);
            before.join(budget.remainingNanos(), TimeUnit.NANOSECONDS);
            try {
                var report = input.flush(budget.remaining());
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
