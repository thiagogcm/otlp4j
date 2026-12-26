package dev.nthings.otlp4j.codec;

/// Where the values of a repeated field are in a message, so that any of them can be read when it is needed.
final class WireTable {

    private final WireReader in;
    private final IntArray positions = new IntArray();

    WireTable(WireBytes message) {
        this.in = new WireReader(message);
    }

    /// Adds the value that `reader` is in front of, and has it pass over the value.
    ///
    /// @param reader a reader of the same message
    /// @param tag    the tag that was read for the value
    void add(WireReader reader, int tag) {
        positions.add(reader.position());
        reader.skip(tag);
    }

    int size() {
        return positions.size();
    }

    /// The reader of this table, in front of the value at `index`. It stays there until the next call.
    WireReader at(int index) {
        in.moveTo(positions.get(index));
        return in;
    }
}
