package dev.nthings.otlp4j.codec;

/// The ways in which the [wire format](https://protobuf.dev/programming-guides/encoding/) of protobuf writes a value.
/// Each value follows a tag, which is the number of its field together with one of these.
final class WireType {

    static final int VARINT = 0;
    static final int FIXED64 = 1;
    static final int LENGTH_DELIMITED = 2;
    static final int START_GROUP = 3;
    static final int END_GROUP = 4;
    static final int FIXED32 = 5;

    private WireType() {}

    static int tag(int number, int wireType) {
        return number << 3 | wireType;
    }

    /// The number of the field that a tag belongs to.
    static int number(int tag) {
        return tag >>> 3;
    }

    static int of(int tag) {
        return tag & 7;
    }
}
