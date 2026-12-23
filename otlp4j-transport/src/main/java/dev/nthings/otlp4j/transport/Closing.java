package dev.nthings.otlp4j.transport;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

/// Turns a shutdown that may be interrupted or run out of time into an [AutoCloseable#close()].
final class Closing {

    @FunctionalInterface
    interface Shutdown {
        void within(Duration timeout) throws InterruptedException, TimeoutException;
    }

    private Closing() {}

    static void within(Duration timeout, Shutdown shutdown) {
        try {
            shutdown.within(timeout);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted during the shutdown", interrupted);
        } catch (TimeoutException late) {
            throw new IllegalStateException("the shutdown did not end within " + timeout, late);
        }
    }
}
