package dev.nthings.otlp4j.transport;

import java.util.concurrent.CompletableFuture;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;

/// Runs a blocking operation on a thread of its own, for a test that acts while it is under way.
final class Background {

    private Background() {}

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
