package dev.nthings.otlp4j.core.consumer;

import java.lang.ref.WeakReference;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;

/// The [ConsumeContext] of one request: cancelled when its deadline passes or when the source of the
/// request cancels it, until its owner closes it.
///
/// The deadline is watched only while someone waits for cancellation: no timer exists until the first
/// [#onCancel] registration, and [#close] cancels it. A receiver opens one context per request, passes
/// the request's own cancellation signal as `cancelledBy`, and closes the context when the response is
/// settled, so a finished request leaves no timer behind. [ConsumeContext#of] and
/// [ConsumeContext#defaults] return contexts of this kind with no external cancellation source.
///
/// Callbacks run at most once each. A callback registered after cancellation runs immediately on the
/// registering thread; one triggered by the deadline timer or by `cancelledBy` runs on a virtual
/// thread, so a blocked callback cannot delay other contexts or the source's thread.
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
    private final Object lock = new Object();
    private final List<Runnable> callbacks = new ArrayList<>();
    private volatile boolean cancelled;
    private boolean closed;
    private @Nullable ScheduledFuture<?> deadlineTask;

    private RequestContext(ClientMetadata metadata, Deadline deadline, Clock clock) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.deadline = Objects.requireNonNull(deadline, "deadline");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /// Opens a context cancelled by its deadline, measured on `clock`, or by the completion of
    /// `cancelledBy`, whichever comes first.
    ///
    /// @param metadata    the request's client metadata
    /// @param deadline    the request's deadline
    /// @param clock       the clock the deadline is measured on
    /// @param cancelledBy a stage that completes when the request's source cancels it
    /// @return the open context
    public static RequestContext open(
            ClientMetadata metadata, Deadline deadline, Clock clock, CompletionStage<?> cancelledBy) {
        var context = new RequestContext(metadata, deadline, clock);
        cancelledBy.whenComplete((ignored, failure) -> context.cancelAsynchronously());
        return context;
    }

    static RequestContext of(ClientMetadata metadata, Deadline deadline) {
        return new RequestContext(metadata, deadline, Clock.systemUTC());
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

    /// Ends the request: the deadline is no longer watched, and callbacks that have not run never run.
    /// Closing is idempotent.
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
        if (deadlineTask != null || deadline.at().equals(Instant.MAX)) {
            return List.of();
        }
        var delayMillis = delayMillis();
        if (delayMillis <= 0) {
            return cancelLocked();
        }
        // The scheduler holds the context weakly: a context nobody references any more cannot be
        // cancelled observably, and must not stay reachable until its deadline.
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
            var remaining = Duration.between(clock.instant(), deadline.at());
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
            // A wall-clock adjustment can fire the timer early; watch again rather than stay armed.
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
                } catch (RuntimeException ignored) {
                    // No caller to report to; every callback was attempted before the first failure.
                }
            });
        }
    }

    /// Runs every callback, rethrowing the first failure after all have run.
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
