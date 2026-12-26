package dev.nthings.otlp4j.codec;

import java.util.Arrays;

/// Where the values of a repeated field are in a message, so that any of them can be read when it is needed.
final class WireTable {

    private final WireReader in;
    private int[] positions = {};
    private int size;

    WireTable(WireBytes message) {
        this.in = new WireReader(message);
    }

    /// Adds the value that starts at `position`.
    void add(int position) {
        if (size == positions.length) {
            positions = Arrays.copyOf(positions, Math.max(16, 2 * size));
        }
        positions[size++] = position;
    }

    int size() {
        return size;
    }

    /// The reader of this table, in front of the value at `index`. It stays there until the next call.
    WireReader at(int index) {
        in.moveTo(positions[index]);
        return in;
    }
}
