package dev.nthings.otlp4j.core.delivery;

/// Tells the workers of a queue, once, that it is stopping.
final class StopSignal {

    private volatile boolean raised;

    void raise() {
        raised = true;
    }

    boolean isRaised() {
        return raised;
    }
}
