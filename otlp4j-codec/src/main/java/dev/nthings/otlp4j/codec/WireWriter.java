package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.model.DoubleValues;
import dev.nthings.otlp4j.model.LongValues;
import dev.nthings.otlp4j.model.ProfileId;
import dev.nthings.otlp4j.model.SpanId;
import dev.nthings.otlp4j.model.TraceId;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/// Writes the [wire format](https://protobuf.dev/programming-guides/encoding/) of protobuf back to front.
///
/// The length of a message goes in front of it, so when the content is written first, its length is known without
/// measuring it before or moving it afterwards. The caller therefore writes the last field of a message first and the
/// first one last. For a message inside another one it keeps the [#size()] from before its fields, and passes it to
/// [#message] after them.
///
/// A field that has the default value of its type is left out. Where that would mean something else, namely in a oneof,
/// for an optional field and for an element of a repeated one, the methods that start with `put` write it nevertheless.
final class WireWriter {

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG_BIG_ENDIAN =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

    private static final int MAX_VARINT_BYTES = 10;

    /// The largest array that every virtual machine can create.
    private static final int MAX_LENGTH = Integer.MAX_VALUE - 8;

    /// Longer text is encoded by the JDK, which is faster but creates an array.
    private static final int SHORT_TEXT = 64;

    /// How many keys are remembered. A power of two.
    private static final int KEYS = 128;
    private static final String[] NO_KEYS = {};

    private byte[] bytes;
    /// Where in `bytes` that starts which has been written. It goes on to the end.
    private int start;

    /// The keys that were written before, each with the [#size()] right after its text.
    private String[] keys = NO_KEYS;
    private int[] keySizes = {};

    WireWriter(int expectedSize) {
        bytes = new byte[Math.max(expectedSize, MAX_VARINT_BYTES)];
        start = bytes.length;
    }

    /// How many bytes have been written.
    int size() {
        return bytes.length - start;
    }

    /// Ends a message, whose fields have all been written, as the value of a field.
    ///
    /// @param before the [#size()] from before its fields
    void message(int tag, int before) {
        varint(size() - before);
        varint(tag);
    }

    void string(int tag, String value) {
        if (!value.isEmpty()) {
            putString(tag, value);
        }
    }

    void putString(int tag, String value) {
        varint(text(value));
        varint(tag);
    }

    /// Writes a string that probably was written before, such as the key of an attribute.
    void key(int tag, String key) {
        var length = key.length();
        if (length == 0) {
            return;
        }
        if (keys.length == 0) {
            keys = new String[KEYS];
            keySizes = new int[KEYS];
        }
        var hash = key.hashCode();
        var slot = (hash ^ hash >>> 16) & KEYS - 1;
        // The length of the text is that of its bytes only for ASCII, and nothing else is remembered.
        if (key.equals(keys[slot])) {
            reserve(length);
            start -= length;
            System.arraycopy(bytes, bytes.length - keySizes[slot], bytes, start, length);
            varint(length);
        } else {
            var written = text(key);
            if (written == length) {
                keys[slot] = key;
                keySizes[slot] = size();
            }
            varint(written);
        }
        varint(tag);
    }

    /// Writes text as UTF-8, with `?` in place of an unpaired surrogate.
    ///
    /// @return the number of bytes
    private int text(String text) {
        var length = text.length();
        if (length > SHORT_TEXT) {
            return raw(text.getBytes(StandardCharsets.UTF_8));
        }
        reserve(length);
        var from = start - length;
        for (var i = 0; i < length; i++) {
            var c = text.charAt(i);
            if (c >= 0x80) {
                return raw(text.getBytes(StandardCharsets.UTF_8));
            }
            bytes[from + i] = (byte) c;
        }
        start = from;
        return length;
    }

    void bytes(int tag, byte[] value) {
        if (value.length > 0) {
            putBytes(tag, value);
        }
    }

    void putBytes(int tag, byte[] value) {
        varint(raw(value));
        varint(tag);
    }

    /// Writes what is encoded already.
    ///
    /// @return the number of bytes
    private int raw(byte[] value) {
        reserve(value.length);
        start -= value.length;
        System.arraycopy(value, 0, bytes, start, value.length);
        return value.length;
    }

    void traceId(int tag, TraceId id) {
        if (!id.isEmpty()) {
            id(tag, id.high(), id.low());
        }
    }

    void profileId(int tag, ProfileId id) {
        if (!id.isEmpty()) {
            id(tag, id.high(), id.low());
        }
    }

    private void id(int tag, long high, long low) {
        bigEndian64(low);
        bigEndian64(high);
        varint(2 * Long.BYTES);
        varint(tag);
    }

    void spanId(int tag, SpanId id) {
        if (!id.isEmpty()) {
            bigEndian64(id.value());
            varint(Long.BYTES);
            varint(tag);
        }
    }

    private void bigEndian64(long value) {
        reserve(Long.BYTES);
        start -= Long.BYTES;
        LONG_BIG_ENDIAN.set(bytes, start, value);
    }

    /// Writes a number of one of the types that take fewer bytes for a small one.
    void varint(int tag, long value) {
        if (value != 0) {
            putVarint(tag, value);
        }
    }

    void putVarint(int tag, long value) {
        varint(value);
        varint(tag);
    }

    /// Writes a number of 32 bits without a sign.
    void uint32(int tag, int value) {
        varint(tag, Integer.toUnsignedLong(value));
    }

    /// Writes a signed number so that small negative ones are short.
    void zigZag32(int tag, int value) {
        uint32(tag, value << 1 ^ value >> Integer.SIZE - 1);
    }

    void bool(int tag, boolean value) {
        varint(tag, value ? 1 : 0);
    }

    void fixed32(int tag, int value) {
        if (value != 0) {
            reserve(Integer.BYTES);
            start -= Integer.BYTES;
            INT.set(bytes, start, value);
            varint(tag);
        }
    }

    void fixed64(int tag, long value) {
        if (value != 0) {
            putFixed64(tag, value);
        }
    }

    void putFixed64(int tag, long value) {
        reserve(Long.BYTES);
        start -= Long.BYTES;
        LONG.set(bytes, start, value);
        varint(tag);
    }

    void float64(int tag, double value) {
        fixed64(tag, Double.doubleToRawLongBits(value));
    }

    void putFloat64(int tag, double value) {
        putFixed64(tag, Double.doubleToRawLongBits(value));
    }

    /// Writes the numbers of a repeated field together.
    void fixed64s(int tag, LongValues values) {
        if (values.isEmpty()) {
            return;
        }
        var length = Math.multiplyExact(values.size(), Long.BYTES);
        reserve(length);
        start -= length;
        for (var i = 0; i < values.size(); i++) {
            LONG.set(bytes, start + i * Long.BYTES, values.getLong(i));
        }
        varint(length);
        varint(tag);
    }

    /// As [#fixed64s].
    void float64s(int tag, DoubleValues values) {
        if (values.isEmpty()) {
            return;
        }
        var length = Math.multiplyExact(values.size(), Double.BYTES);
        reserve(length);
        start -= length;
        for (var i = 0; i < values.size(); i++) {
            LONG.set(bytes, start + i * Double.BYTES, Double.doubleToRawLongBits(values.getDouble(i)));
        }
        varint(length);
        varint(tag);
    }

    /// As [#fixed64s].
    void varints(int tag, LongValues values) {
        if (values.isEmpty()) {
            return;
        }
        var before = size();
        for (var i = values.size() - 1; i >= 0; i--) {
            varint(values.getLong(i));
        }
        message(tag, before);
    }

    /// Writes a number without a tag, for numbers that are written together. [#message] ends them.
    void varint(long value) {
        reserve(MAX_VARINT_BYTES);
        // Most take one byte.
        if ((value & ~0x7fL) == 0) {
            bytes[--start] = (byte) value;
            return;
        }
        start -= (Long.SIZE - Long.numberOfLeadingZeros(value) + 6) / 7;
        var at = start;
        for (var rest = value; ; rest >>>= 7) {
            if ((rest & ~0x7fL) == 0) {
                bytes[at] = (byte) rest;
                return;
            }
            bytes[at++] = (byte) (rest | 0x80);
        }
    }

    private void reserve(int length) {
        if (start < length) {
            var size = size();
            var needed = Math.addExact(size, length);
            var grown = new byte[Math.max(needed, (int) Math.min(MAX_LENGTH, 2L * bytes.length))];
            System.arraycopy(bytes, start, grown, grown.length - size, size);
            bytes = grown;
            start = grown.length - size;
        }
    }

    /// Takes away what has been written since the [#size()] was `before`.
    byte[] take(int before) {
        var end = bytes.length - before;
        var taken = Arrays.copyOfRange(bytes, start, end);
        start = end;
        // The keys may have been in there.
        keys = NO_KEYS;
        return taken;
    }

    /// What has been written. The writer cannot be used any more.
    WireBytes toWireBytes() {
        // An array with much to spare is not worth keeping for as long as the message.
        return start <= size() / 8
                ? WireBytes.of(bytes, start, size())
                : WireBytes.of(Arrays.copyOfRange(bytes, start, bytes.length));
    }

    /// As [#toWireBytes()], but with what has been written since the [#size()] was `before` behind the rest instead of
    /// in front of it.
    WireBytes toWireBytesWithLastPartBehind(int before) {
        var result = new byte[size()];
        var last = result.length - before;
        System.arraycopy(bytes, start + last, result, 0, before);
        System.arraycopy(bytes, start, result, before, last);
        return WireBytes.of(result);
    }
}
