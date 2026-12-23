package dev.nthings.otlp4j.transport;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;

/// Runs a blocking operation on a thread of its own, for a test that acts while it is under way.
final class Background {

    private Background() {}

    /// Cancelling the future with `true` interrupts the operation.
    static <V> FutureTask<V> call(Callable<V> operation) {
        var task = new FutureTask<>(operation);
        Thread.startVirtualThread(task);
        return task;
    }

    static CompletableFuture<Void> run(ThrowingCallable operation) {
        var ended = new CompletableFuture<Void>();
        Thread.startVirtualThread(() -> {
            try {
                operation.call();
                ended.complete(null);
            } catch (Throwable failure) {
                ended.completeExceptionally(failure);
            }
        });
        return ended;
    }
}
