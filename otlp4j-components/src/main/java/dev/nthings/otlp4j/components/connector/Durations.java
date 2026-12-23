package dev.nthings.otlp4j.components.connector;

import java.util.Arrays;

/// A histogram of span durations. Not thread-safe.
final class Durations {

    private final long[] boundsNanos;
    private final long[] bucketCounts;
    private double sumSeconds;

    /// @param boundsNanos the inclusive upper bounds of the buckets, increasing
    Durations(long[] boundsNanos) {
        this.boundsNanos = boundsNanos;
        this.bucketCounts = new long[boundsNanos.length + 1];
    }

    void record(long nanos) {
        var position = Arrays.binarySearch(boundsNanos, nanos);
        bucketCounts[position >= 0 ? position : -position - 1]++;
        sumSeconds += nanos / 1e9;
    }

    /// Adds what `other`, a histogram with the same bounds, has recorded.
    void add(Durations other) {
        for (var i = 0; i < bucketCounts.length; i++) {
            bucketCounts[i] += other.bucketCounts[i];
        }
        sumSeconds += other.sumSeconds;
    }

    long[] bucketCounts() {
        return bucketCounts;
    }

    double sumSeconds() {
        return sumSeconds;
    }
}
