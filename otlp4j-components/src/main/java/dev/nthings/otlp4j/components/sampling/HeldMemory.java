package dev.nthings.otlp4j.components.sampling;

import java.util.IdentityHashMap;
import java.util.Map;

/// Counts the heap that the spans in a tail sampler take, and keeps it below a capacity.
///
/// Thread-safe.
final class HeldMemory {

    private final long capacity;
    private final Map<Arrival.Request, Integer> fragmentsHeld = new IdentityHashMap<>();
    private long bytes;

    HeldMemory(long capacity) {
        this.capacity = capacity;
    }

    /// Takes the room for a request, unless there is too little. A request larger than the capacity gets it once nothing
    /// else is held, because it would never fit otherwise.
    synchronized boolean reserve(Arrival arrival) {
        if (missing(arrival) > 0) {
            return false;
        }
        bytes += arrival.bytes();
        fragmentsHeld.put(arrival.request(), arrival.fragments().size());
        return true;
    }

    /// The bytes that must be released before there is room for a request.
    synchronized long missing(Arrival arrival) {
        return Math.clamp(bytes + arrival.bytes() - capacity, 0, bytes);
    }

    synchronized void release(Arrival.Fragment fragment) {
        bytes -= fragment.bytes();
        if (fragmentsHeld.merge(fragment.request(), -1, Integer::sum) == 0) {
            fragmentsHeld.remove(fragment.request());
            bytes -= fragment.request().sharedBytes();
        }
    }

    synchronized long bytes() {
        return bytes;
    }
}
