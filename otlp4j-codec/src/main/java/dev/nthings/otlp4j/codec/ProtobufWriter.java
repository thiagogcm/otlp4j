package dev.nthings.otlp4j.codec;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/// Writes protobuf's wire format into an array that grows as needed.
///
/// Unlike [com.google.protobuf.CodedOutputStream], it takes text as characters, straight from the buffer
/// of a parser, and a message whose length is not known before it is written.
final class ProtobufWriter {

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    private static final int MAX_VARINT_BYTES = 10;

    /// The bytes of the longest 32-bit varint. The length of a message always takes that many, as protobuf
    /// parsers accept a padded one.
    private static final int LENGTH_BYTES = 5;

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
    /// @return the position to pass to [#endMessage]
    int startMessage() {
        reserve(LENGTH_BYTES);
        count += LENGTH_BYTES;
        return count;
    }

    void endMessage(int start) {
        var length = count - start;
        for (var i = 0; i < LENGTH_BYTES; i++) {
            var more = i < LENGTH_BYTES - 1 ? 0x80 : 0;
            bytes[start - LENGTH_BYTES + i] = (byte) (length >>> 7 * i & 0x7f | more);
        }
    }

    byte[] toByteArray() {
        return Arrays.copyOf(bytes, count);
    }

    private void reserve(int length) {
        if (bytes.length - count < length) {
            bytes = Arrays.copyOf(bytes, Math.max(count + length, 2 * bytes.length));
        }
    }
}
