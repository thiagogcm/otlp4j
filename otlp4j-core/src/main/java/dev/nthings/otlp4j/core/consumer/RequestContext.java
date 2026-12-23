package dev.nthings.otlp4j.core.consumer;

import java.lang.ref.WeakReference;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;

/// The [ConsumeContext] of one request, which its deadline or its source cancels until its owner closes it.
///
/// A timer exists only while someone waits for the cancellation and the context is open, so a finished request
/// leaves none behind. Callbacks run once. A cancellation that comes from the timer or the source runs them on a
/// virtual thread, so that a slow one cannot hold up either.
public final class RequestContext implements ConsumeContext, AutoCloseable {

    private static final ScheduledExecutorService DEADLINE_EXECUTOR = deadlineExecutor();

    private static ScheduledExecutorService deadlineExecutor() {
        var executor = new ScheduledThreadPoolExecutor(
                1, Thread.ofPlatform().daemon().name("otlp4j-consume-deadline-", 0).factory());
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    private final ClientMetadata metadata;
    private final Deadline deadline;
    private final Clock clock;
    private final List<TraceContext> origins;
    private final Object lock = new Object();
    private final List<Runnable> callbacks = new ArrayList<>();
    private volatile boolean cancelled;
    private boolean closed;
    private @Nullable ScheduledFuture<?> deadlineTask;

    private RequestContext(ClientMetadata metadata, Deadline deadline, Clock clock, List<TraceContext> origins) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.deadline = Objects.requireNonNull(deadline, "deadline");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.origins = List.copyOf(origins);
    }

    /// @param clock       the clock the deadline is measured on
    /// @param cancelledBy completes when the source cancels the request
    /// @param origins     the spans the request comes from
    public static RequestContext open(ClientMetadata metadata, Deadline deadline, Clock clock,
            CompletionStage<?> cancelledBy, List<TraceContext> origins) {
        var context = new RequestContext(metadata, deadline, clock, origins);
        cancelledBy.whenComplete((_, _) -> context.cancelAsynchronously());
        return context;
    }

    static RequestContext of(ClientMetadata metadata, Deadline deadline, List<TraceContext> origins) {
        return new RequestContext(metadata, deadline, Clock.systemUTC(), origins);
    }

    @Override
    public ClientMetadata metadata() {
        return metadata;
    }

    @Override
    public Deadline deadline() {
        return deadline;
    }

    @Override
    public List<TraceContext> origins() {
        return origins;
    }

    @Override
    public boolean isCancelled() {
        if (!cancelled && deadline.isExpired(clock)) {
            run(cancel());
        }
        return cancelled;
    }

    @Override
    public void onCancel(Runnable callback) {
        Objects.requireNonNull(callback, "callback");
        List<Runnable> due;
        synchronized (lock) {
            if (cancelled) {
                due = List.of(callback);
            } else if (closed) {
                return;
            } else {
                callbacks.add(callback);
                due = deadline.isExpired(clock) ? cancelLocked() : watchDeadlineLocked();
            }
        }
        run(due);
    }

    /// Ends the request. Callbacks that have not run never will.
    @Override
    public void close() {
        synchronized (lock) {
            closed = true;
            callbacks.clear();
            stopWatchingLocked();
        }
    }

    private List<Runnable> cancel() {
        synchronized (lock) {
            return cancelLocked();
        }
    }

    private List<Runnable> cancelLocked() {
        if (cancelled) {
            return List.of();
        }
        cancelled = true;
        stopWatchingLocked();
        var due = List.copyOf(callbacks);
        callbacks.clear();
        return due;
    }

    private void stopWatchingLocked() {
        if (deadlineTask != null) {
            deadlineTask.cancel(false);
            deadlineTask = null;
        }
    }

    private List<Runnable> watchDeadlineLocked() {
        if (deadlineTask != null || deadline.equals(Deadline.never())) {
            return List.of();
        }
        var delayMillis = delayMillis();
        if (delayMillis <= 0) {
            return cancelLocked();
        }
        // Held weakly, so that a context nobody uses any more does not stay in memory until its deadline.
        var reference = new WeakReference<>(this);
        deadlineTask = DEADLINE_EXECUTOR.schedule(() -> {
            var context = reference.get();
            if (context != null) {
                context.deadlineReached();
            }
        }, delayMillis, TimeUnit.MILLISECONDS);
        return List.of();
    }

    private long delayMillis() {
        try {
            var remaining = deadline.remaining(clock);
            if (remaining.isNegative() || remaining.isZero()) {
                return 0L;
            }
            // Round up: a truncated millisecond could fire before the deadline.
            var millis = remaining.toMillis();
            return remaining.minusMillis(millis).isZero() ? millis : Math.addExact(millis, 1L);
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    private void deadlineReached() {
        List<Runnable> due;
        synchronized (lock) {
            deadlineTask = null;
            // The timer fires early when the wall clock was set back.
            due = deadline.isExpired(clock) ? cancelLocked() : closed ? List.of() : watchDeadlineLocked();
        }
        runAsynchronously(due);
    }

    private void cancelAsynchronously() {
        runAsynchronously(cancel());
    }

    private static void runAsynchronously(List<Runnable> due) {
        if (!due.isEmpty()) {
            Thread.ofVirtual().name("otlp4j-cancel").start(() -> {
                try {
                    run(due);
                } catch (RuntimeException _) {
                    // Nobody to report to.
                }
            });
        }
    }

    /// Runs every callback, then rethrows the first failure.
    private static void run(List<Runnable> due) {
        RuntimeException first = null;
        for (var callback : due) {
            try {
                callback.run();
            } catch (RuntimeException failure) {
                if (first == null) {
                    first = failure;
                }
            }
        }
        if (first != null) {
            throw first;
        }
    }
}
