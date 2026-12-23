package dev.nthings.otlp4j.components.memory;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.util.function.LongSupplier;

/// Measures the heap that the application retains.
final class HeapGauge {

    private HeapGauge() {}

    /// The bytes that survived the last collection of each heap pool. Used heap also counts garbage the JVM
    /// has had no reason to collect, so a healthy application with a large heap would read as one under
    /// pressure, and stay so while idle. The reading changes only when the JVM collects, except that it
    /// never exceeds the heap in use.
    static LongSupplier retainedBytes() {
        var heap = ManagementFactory.getMemoryMXBean();
        var pools = ManagementFactory.getMemoryPoolMXBeans().stream()
                .filter(pool -> pool.getType() == MemoryType.HEAP)
                .toList();
        return () -> Math.min(
                heap.getHeapMemoryUsage().getUsed(),
                pools.stream().mapToLong(HeapGauge::retained).sum());
    }

    private static long retained(MemoryPoolMXBean pool) {
        var afterCollection = pool.getCollectionUsage();
        // Null for a pool the JVM does not collect; everything in such a pool is retained.
        return (afterCollection != null ? afterCollection : pool.getUsage()).getUsed();
    }
}
