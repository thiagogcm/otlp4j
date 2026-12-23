package dev.nthings.otlp4j.core.delivery;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/// Tells the workers of a queue, once, that it is stopping.
final class StopSignal {

    private final CountDownLatch raised = new CountDownLatch(1);

    void raise() {
        raised.countDown();
    }

    boolean isRaised() {
        return raised.getCount() == 0;
    }

    /// Waits for `delay`, or until the queue stops.
    ///
    /// @return whether the queue is stopping
    boolean await(Duration delay) throws InterruptedException {
        return raised.await(TimeUnit.NANOSECONDS.convert(delay), TimeUnit.NANOSECONDS);
    }
}
