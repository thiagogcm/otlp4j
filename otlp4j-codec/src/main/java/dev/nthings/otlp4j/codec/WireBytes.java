package dev.nthings.otlp4j.codec;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

/// An encoded message: a part of an array that nobody changes any more, so that it can be passed on without a copy.
///
/// Two are equal when their bytes are.
public final class WireBytes {

    private final byte[] array;
    private final int offset;
    private final int size;

    private WireBytes(byte[] array, int offset, int size) {
        this.array = array;
        this.offset = offset;
        this.size = size;
    }

    /// All of `array`, which the caller hands over.
    public static WireBytes of(byte[] array) {
        return new WireBytes(array, 0, array.length);
    }

    /// The first `size` bytes of `array`, which the caller hands over.
    public static WireBytes of(byte[] array, int size) {
        return of(array, 0, size);
    }

    static WireBytes of(byte[] array, int offset, int size) {
        Objects.checkFromIndexSize(offset, size, array.length);
        return new WireBytes(array, offset, size);
    }

    /// A part of `array`, which the caller hands over. It is copied when the array has much to spare, which is not worth
    /// keeping for as long as the message.
    static WireBytes trimmed(byte[] array, int offset, int size) {
        return array.length - size <= size / 8 ? of(array, offset, size) : copyOf(array, offset, offset + size);
    }

    /// A copy of `array` from the index `from` up to `to`.
    static WireBytes copyOf(byte[] array, int from, int to) {
        return of(Arrays.copyOfRange(array, from, to));
    }

    /// The remaining bytes of `buffer`, which the caller hands over. They are copied only from a buffer that does not
    /// give access to its array.
    static WireBytes of(ByteBuffer buffer) {
        if (buffer.hasArray()) {
            return new WireBytes(buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
        }
        var copy = new byte[buffer.remaining()];
        buffer.duplicate().get(copy);
        return of(copy);
    }

    /// The array that contains the message, from [#offset()] on. It must not be changed.
    public byte[] array() {
        return array;
    }

    public int offset() {
        return offset;
    }

    public int size() {
        return size;
    }

    /// The message as a buffer, whose content must not be changed.
    ByteBuffer asByteBuffer() {
        return ByteBuffer.wrap(array, offset, size).slice();
    }

    /// A copy of the message.
    public byte[] toByteArray() {
        return Arrays.copyOfRange(array, offset, offset + size);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof WireBytes that
                && Arrays.equals(array, offset, offset + size, that.array, that.offset, that.offset + that.size);
    }

    @Override
    public int hashCode() {
        return asByteBuffer().hashCode();
    }

    @Override
    public String toString() {
        return "WireBytes(" + size + ")";
    }
}
