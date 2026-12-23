package dev.nthings.otlp4j.components.memory;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.ref.Reference;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class HeapGaugeTest {

    private static final int CHUNK = 64 * 1024;
    private static final int ALLOCATED = 32 * 1024 * 1024;

    /// A field, so the JIT cannot remove the allocations stored in it.
    private volatile byte[] lastChunk = {};

    @Test
    void countsRetainedMemoryButNotGarbage() {
        var gauge = HeapGauge.retainedBytes();
        System.gc();
        var before = gauge.getAsLong();

        // Each chunk is garbage as soon as the next one replaces it, so a collection the JVM starts on
        // its own along the way does not change what is retained.
        for (var allocated = 0; allocated < ALLOCATED; allocated += CHUNK) {
            lastChunk = new byte[CHUNK];
        }
        assertThat(gauge.getAsLong()).as("garbage").isLessThan(before + ALLOCATED / 2);

        var retained = IntStream.range(0, ALLOCATED / CHUNK).mapToObj(ignored -> new byte[CHUNK]).toList();
        System.gc();
        assertThat(gauge.getAsLong()).as("survived a collection").isGreaterThan(before + ALLOCATED / 2);
        Reference.reachabilityFence(retained);
    }
}
