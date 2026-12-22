package dev.nthings.otlp4j.components.internal;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.components.internal.MemoryLimiter.State;
import java.lang.ref.Reference;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class MemoryLimiterTest {

    private static final int CHUNK = 64 * 1024;
    private static final int ALLOCATED = 32 * 1024 * 1024;

    /// A field, so the JIT cannot remove the allocations stored in it.
    private volatile byte[] lastChunk = {};

    private final AtomicLong used = new AtomicLong();
    private final MemoryLimiter limiter = new MemoryLimiter(used::get, 100, 200);

    @Test
    void samplesNormalBelowTheSoftThreshold() {
        used.set(99);
        assertThat(limiter.refresh()).isEqualTo(State.NORMAL);
        assertThat(limiter.state()).isEqualTo(State.NORMAL);
    }

    @Test
    void samplesSoftAtTheSoftThreshold() {
        used.set(100);
        assertThat(limiter.refresh()).isEqualTo(State.SOFT);
    }

    @Test
    void samplesHardAtTheHardThreshold() {
        used.set(200);
        assertThat(limiter.refresh()).isEqualTo(State.HARD);
    }

    @Test
    void recoversToNormalWhenUsedMemoryDropsBackUnderSoft() {
        used.set(250);
        assertThat(limiter.refresh()).isEqualTo(State.HARD);
        used.set(50);
        assertThat(limiter.refresh()).isEqualTo(State.NORMAL);
    }

    @Test
    void theHeapGaugeCountsRetainedMemoryButNotGarbage() {
        var gauge = MemoryLimiter.heapGauge();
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
