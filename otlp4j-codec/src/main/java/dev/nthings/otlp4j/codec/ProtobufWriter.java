package dev.nthings.otlp4j.codec;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/// Writes protobuf's wire format into an array that grows as needed.
///
/// Unlike the `CodedOutputStream` of the protobuf library, it takes text as characters, straight from the buffer
/// of a parser, and a message whose length is not known before it is written. The length goes in front of the
/// message, so room is left for it, and the message is moved when it turns out to take more or less. That is rare,
/// because messages of one kind are mostly about as long as each other.
final class ProtobufWriter {

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    private static final int MAX_VARINT_BYTES = 10;

    private byte[] bytes;
    private int count;

    ProtobufWriter(int expectedSize) {
        bytes = new byte[Math.max(expectedSize, MAX_VARINT_BYTES)];
    }

    void varint(long value) {
        reserve(MAX_VARINT_BYTES);
        while ((value & ~0x7fL) != 0) {
            bytes[count++] = (byte) (value | 0x80);
            value >>>= 7;
        }
        bytes[count++] = (byte) value;
    }

    void fixed32(int value) {
        reserve(Integer.BYTES);
        INT.set(bytes, count, value);
        count += Integer.BYTES;
    }

    void fixed64(long value) {
        reserve(Long.BYTES);
        LONG.set(bytes, count, value);
        count += Long.BYTES;
    }

    void bytes(byte[] value) {
        varint(value.length);
        reserve(value.length);
        System.arraycopy(value, 0, bytes, count, value.length);
        count += value.length;
    }

    /// Writes what is encoded already.
    void raw(byte[] source, int from, int to) {
        reserve(to - from);
        System.arraycopy(source, from, bytes, count, to - from);
        count += to - from;
    }

    /// Writes text as UTF-8, with `?` in place of an unpaired surrogate.
    void string(char[] chars, int offset, int length) {
        var start = count;
        varint(length);
        reserve(length);
        // Telemetry is mostly ASCII, which takes one byte per character.
        for (var i = 0; i < length; i++) {
            var c = chars[offset + i];
            if (c >= 0x80) {
                count = start;
                bytes(new String(chars, offset, length).getBytes(StandardCharsets.UTF_8));
                return;
            }
            bytes[count++] = (byte) c;
        }
    }

    /// Starts a message that is a field of another one.
    ///
    /// @param lengthBytes how many bytes its length probably takes
    /// @return the position to pass to [#endMessage]
    int startMessage(int lengthBytes) {
        reserve(lengthBytes);
        var start = count;
        count += lengthBytes;
        return start;
    }

    /// Ends the message that `start` was returned for.
    ///
    /// @param lengthBytes what was passed to [#startMessage]
    /// @return how many bytes its length takes
    int endMessage(int start, int lengthBytes) {
        var length = count - start - lengthBytes;
        var needed = varintSize(length);
        if (needed != lengthBytes) {
            reserve(Math.max(0, needed - lengthBytes));
            System.arraycopy(bytes, start + lengthBytes, bytes, start + needed, length);
        }
        count = start;
        varint(length);
        count += length;
        return needed;
    }

    /// The bytes of a varint, seven bits each.
    static int varintSize(int value) {
        return (Integer.SIZE - Integer.numberOfLeadingZeros(value | 1) + 6) / 7;
    }

    /// What has been written. The writer cannot be used any more.
    WireBytes toWireBytes() {
        // An array with much to spare is not worth keeping for as long as the message.
        return bytes.length - count <= count / 8
                ? WireBytes.of(bytes, count)
                : WireBytes.of(Arrays.copyOf(bytes, count));
    }

    private void reserve(int length) {
        if (bytes.length - count < length) {
            bytes = Arrays.copyOf(bytes, Math.max(count + length, 2 * bytes.length));
        }
    }
}
