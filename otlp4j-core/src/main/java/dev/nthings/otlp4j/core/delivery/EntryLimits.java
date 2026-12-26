package dev.nthings.otlp4j.core.delivery;

/// What a payload takes in a queue beside its own bytes, whatever its size.
///
/// The objects that track a payload take a few hundred bytes of heap, which for a payload of one short log record is most
/// of what it costs. A capacity that counted only the encoded bytes would let small payloads take many times its size.
///
/// @param bytes the bytes each payload counts against the capacity beside its own
/// @param most  the most payloads the queue holds
record EntryLimits(long bytes, long most) {

    /// Only the bytes of a payload count.
    static final EntryLimits NONE = new EntryLimits(0, Long.MAX_VALUE);

    /// An estimate for a 64-bit JVM with compressed pointers, of a payload that is a batch of its own.
    static final long ENTRY_BYTES = 384;

    /// The part of the heap that may track payloads whose bytes are not in the heap.
    private static final int INDEX_HEAP_PARTS = 16;

    /// For payloads that are in the heap with their bytes, which the capacity therefore covers.
    static EntryLimits inMemory() {
        return new EntryLimits(ENTRY_BYTES, Long.MAX_VALUE);
    }

    /// For payloads on disk. The capacity is then one of the disk and may be larger than the heap, so their number is
    /// limited by the heap as well.
    static EntryLimits onDisk() {
        return new EntryLimits(ENTRY_BYTES,
                Math.max(1, Runtime.getRuntime().maxMemory() / INDEX_HEAP_PARTS / ENTRY_BYTES));
    }

    /// What `payloads` payloads that weigh `bytes` together count against the capacity.
    long charge(long bytes, int payloads) {
        return bytes + this.bytes * payloads;
    }
}
