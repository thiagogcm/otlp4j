package dev.nthings.otlp4j.service.internal;

import dev.nthings.otlp4j.core.component.Receiver;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Downstream;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.SignalData;
import java.time.Clock;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/// A receiver without a port, which the application feeds. The monitor linearizes admission, barriers and shutdown.
public final class ApplicationInput<T extends SignalData> implements Receiver {

    private final Downstream<T> next;
    private final Clock clock;
    private boolean accepting;
    private final Set<CompletableFuture<Void>> pending = new HashSet<>();

    public ApplicationInput(Downstream<T> next, Clock clock) {
        this.next = next;
        this.clock = clock;
    }

    public DeliveryResult submit(T batch, ConsumeContext context) throws InterruptedException {
        Objects.requireNonNull(context, "context");
        var payload = Payload.of(batch);
        var completion = new CompletableFuture<Void>();
        synchronized (this) {
            if (!accepting) {
                return DeliveryResult.shuttingDown("application input is not running");
            }
            if (context.deadline().isExpired(clock)) {
                return DeliveryResult.permanent("submission deadline elapsed");
            }
            pending.add(completion);
        }
        try {
            return next.consume(context, payload);
        } finally {
            settled(completion);
        }
    }

    private void settled(CompletableFuture<Void> completion) {
        synchronized (this) {
            pending.remove(completion);
        }
        completion.complete(null);
    }

    @Override
    public synchronized void start() {
        accepting = true;
    }

    @Override
    public FlushReport flush(TimeBudget budget) throws Exception {
        awaitPending(budget);
        return FlushReport.empty();
    }

    @Override
    public void shutdown(TimeBudget budget) throws Exception {
        synchronized (this) {
            accepting = false;
        }
        awaitPending(budget);
    }

    /// Waits for the submissions made before this call.
    private void awaitPending(TimeBudget budget) throws Exception {
        CompletableFuture<?>[] before;
        synchronized (this) {
            before = pending.toArray(CompletableFuture[]::new);
        }
        CompletableFuture.allOf(before).get(budget.remainingNanos(), TimeUnit.NANOSECONDS);
    }
}
