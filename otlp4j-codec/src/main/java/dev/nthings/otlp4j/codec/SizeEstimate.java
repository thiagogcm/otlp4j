package dev.nthings.otlp4j.codec;

import java.util.function.Consumer;

/// Guesses how large a request will be from the one before it, so that the array for it neither has to grow nor is much
/// too large. It does not matter when threads overwrite the guesses of each other.
final class SizeEstimate {

    private static final int MIN = 512;

    /// More is not taken before it is needed, because one request says little about the next one.
    private static final int MAX = 1 << 20;

    private int bytesPerItem = 256;

    /// Encodes a request that `content` writes.
    WireBytes encode(long items, Consumer<WireWriter> content) {
        var out = new WireWriter(of(items));
        content.accept(out);
        learn(items, out.size());
        return out.toWireBytes();
    }

    int of(long items) {
        return (int) Math.clamp(items * bytesPerItem, MIN, MAX);
    }

    void learn(long items, int size) {
        if (items > 0) {
            // A little more, because what is missing costs more than what is left over.
            bytesPerItem = (int) Math.min(MAX, size / items + size / items / 16 + 1);
        }
    }
}
