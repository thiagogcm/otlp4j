package dev.nthings.otlp4j.transport.internal.protocol;

/// Lets other threads interrupt an operation of the thread that opens this, and only while the operation lasts.
///
/// An interruption that arrives as the operation ends is cleared, so that the thread does not carry it into what it
/// does next.
public final class Interruption implements AutoCloseable {

    private final Thread thread = Thread.currentThread();
    private boolean requested;
    private boolean closed;

    /// Interrupts the operation, unless it has ended.
    public synchronized void request() {
        if (!closed) {
            requested = true;
            thread.interrupt();
        }
    }

    public synchronized boolean isRequested() {
        return requested;
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (requested) {
            Thread.interrupted();
        }
    }
}
