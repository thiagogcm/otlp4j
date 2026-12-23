package dev.nthings.otlp4j.service;

import dev.nthings.otlp4j.core.component.Component;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.result.LossLedger;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/// Makes the lifecycle calls of one component, each on a virtual thread of its own, so that a component
/// that hangs costs its caller no more than the time budget. The calls never overlap: one that outlives
/// its budget holds the turn until it returns, and the next waits for it.
final class ComponentLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ComponentLifecycle.class);

    private static final Duration LONGEST_RESERVE = Duration.ofMillis(500);

    private final ComponentId id;
    private final Component component;
    private final LossLedger losses;
    private final ReentrantLock turn = new ReentrantLock();
    private volatile @Nullable FutureTask<Void> shutdown;

    /// @param losses collects what every flush of the component reports, also one its caller gave up on
    ComponentLifecycle(ComponentId id, Component component, LossLedger losses) {
        this.id = id;
        this.component = component;
        this.losses = losses;
    }

    ComponentId id() {
        return id;
    }

    /// Starts the component. A start that runs out of time is interrupted.
    void start(TimeBudget budget) {
        var start = run("start", budget, () -> {
            turn.lockInterruptibly();
            try {
                if (shutdown != null) {
                    throw new IllegalStateException("the component is already shutting down");
                }
                component.start();
                return null;
            } finally {
                turn.unlock();
            }
        });
        try {
            await(start, "start", budget);
        } finally {
            start.cancel(true);
        }
    }

    /// Flushes the component. One that is shutting down has nothing left to flush.
    void flush(TimeBudget budget) {
        await(run("flush", budget, () -> {
            if (!turn.tryLock(budget.remainingNanos(), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException("an earlier lifecycle call has not returned");
            }
            try {
                if (shutdown == null) {
                    losses.add(Objects.requireNonNull(
                            component.flush(shareOf(budget)), "component returned a null flush report"));
                }
                return null;
            } finally {
                turn.unlock();
            }
        }), "flush", budget);
    }

    /// Shuts the component down, once. The shutdown goes on after the budget is spent.
    void shutdown(TimeBudget budget) {
        await(shuttingDown(budget), "shutdown", budget);
    }

    private synchronized FutureTask<Void> shuttingDown(TimeBudget budget) {
        var running = shutdown;
        if (running == null) {
            running = new FutureTask<>(logged("shutdown", budget, () -> {
                turn.lock();
                try {
                    component.shutdown(shareOf(budget));
                    return null;
                } finally {
                    turn.unlock();
                }
            }));
            // Set before it runs, so that no start or flush takes the turn after it.
            shutdown = running;
            Thread.ofVirtual().name("otlp-shutdown-" + id).start(running);
        }
        return running;
    }

    /// The part of the budget the component is told about. The rest lets one that runs out of time, and
    /// stops, report what became of its telemetry before the caller stops waiting.
    private static TimeBudget shareOf(TimeBudget budget) {
        var remaining = budget.remaining();
        var reserve = remaining.dividedBy(10);
        return TimeBudget.of(remaining.minus(reserve.compareTo(LONGEST_RESERVE) < 0 ? reserve : LONGEST_RESERVE));
    }

    private FutureTask<Void> run(String phase, TimeBudget budget, Callable<Void> call) {
        var task = new FutureTask<>(logged(phase, budget, call));
        Thread.ofVirtual().name("otlp-" + phase + "-" + id).start(task);
        return task;
    }

    /// Logs how long `call` took. Of one that outlives its budget the log is the only witness, because its
    /// caller has stopped waiting.
    private Callable<Void> logged(String phase, TimeBudget budget, Callable<Void> call) {
        return () -> {
            var begun = System.nanoTime();
            try {
                call.call();
            } catch (Throwable failure) {
                if (budget.isSpent()) {
                    log.warn("{} of {} failed after its time was up", phase, id, failure);
                }
                throw failure;
            }
            var late = budget.isSpent();
            log.atLevel(late ? Level.WARN : Level.DEBUG).log("{} of {} took {} ms{}", phase, id,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begun), late ? ", more than it was given" : "");
            return null;
        };
    }

    private void await(FutureTask<Void> call, String phase, TimeBudget budget) {
        try {
            call.get(budget.remainingNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException late) {
            throw new GatewayLifecycleException(id, phase + " of " + id + " exceeded the gateway deadline", late);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new GatewayLifecycleException(id, phase + " of " + id + " was interrupted", interrupted);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof Error fatal) {
                throw fatal;
            }
            throw new GatewayLifecycleException(id, phase + " of " + id + " failed", failed.getCause());
        }
    }
}
