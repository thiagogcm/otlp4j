package dev.nthings.otlp4j.core.delivery;

import java.util.List;

/// Tells the workers of a queue, once, that it is stopping, and then that there is no time left.
final class StopSignal {

    private volatile boolean raised;
    private volatile boolean interrupting;

    void raise() {
        raised = true;
    }

    boolean isRaised() {
        return raised;
    }

    void interrupt(List<Thread> workers) {
        interrupting = true;
        workers.forEach(Thread::interrupt);
    }

    /// Whether an interruption of a worker may be the queue's. It is any other's until this is true.
    boolean isInterrupting() {
        return interrupting;
    }
}
