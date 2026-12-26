package dev.nthings.otlp4j.components.connector;

import dev.nthings.otlp4j.model.LongValues;

/// A histogram of span durations. Not thread-safe.
final class Durations {

    private final long[] bucketCounts;
    private long count;
    private double sumSeconds;

    /// @param buckets how many buckets it has, one more than it has bounds
    Durations(int buckets) {
        this.bucketCounts = new long[buckets];
    }

    /// @param bucket the bucket that `nanos` belongs in
    void record(int bucket, long nanos) {
        bucketCounts[bucket]++;
        count++;
        sumSeconds += nanos / 1e9;
    }

    /// Adds what `other`, a histogram with the same bounds, has recorded.
    void add(Durations other) {
        for (var i = 0; i < bucketCounts.length; i++) {
            bucketCounts[i] += other.bucketCounts[i];
        }
        count += other.count;
        sumSeconds += other.sumSeconds;
    }

    LongValues bucketCounts() {
        return LongValues.of(bucketCounts);
    }

    long count() {
        return count;
    }

    double sumSeconds() {
        return sumSeconds;
    }
}
