package dev.nthings.otlp4j.codec;

import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/// A value that the first caller computes and the others share.
final class Lazy<V> implements Supplier<V> {

    private final Supplier<V> compute;
    private volatile @Nullable V value;

    Lazy(Supplier<V> compute) {
        this.compute = compute;
    }

    @Override
    public V get() {
        var computed = value;
        if (computed == null) {
            synchronized (this) {
                computed = value;
                if (computed == null) {
                    computed = compute.get();
                    value = computed;
                }
            }
        }
        return computed;
    }

    boolean isComputed() {
        return value != null;
    }
}
