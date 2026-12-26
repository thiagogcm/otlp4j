package dev.nthings.otlp4j.transport.internal.protocol;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/// A few objects that are kept for reuse, because each is expensive to create. It has as many as there are processors,
/// since what uses them is computing. Whoever finds none gets a new one, so nobody waits.
///
/// Thread-safe. A thread-local variable would keep one for each of any number of virtual threads.
final class Idle<V> {

    private final ArrayBlockingQueue<V> idle = new ArrayBlockingQueue<>(Runtime.getRuntime().availableProcessors());
    private final Supplier<V> create;
    private final Consumer<V> discard;

    /// @param discard frees what the garbage collector would not free at once
    Idle(Supplier<V> create, Consumer<V> discard) {
        this.create = create;
        this.discard = discard;
    }

    V take() {
        @Nullable V kept = idle.poll();
        return kept != null ? kept : create.get();
    }

    /// Takes back an object, which must be as good as new.
    void giveBack(V used) {
        if (!idle.offer(used)) {
            discard.accept(used);
        }
    }
}
