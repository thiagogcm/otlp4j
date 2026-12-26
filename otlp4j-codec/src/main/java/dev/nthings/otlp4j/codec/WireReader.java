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
import org.jspecify.annotations.Nullable;

/// Reads the [wire format](https://protobuf.dev/programming-guides/encoding/) of protobuf from an array.
///
/// It takes and refuses what a protobuf parser does. The caller loops over the fields of a message until [#tag] returns
/// 0, and passes every tag it does not know to [#skip]. A known number with another wire type is such a tag.
///
/// Whatever is malformed fails with a [MalformedMessageException].
final class WireReader {

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG_BIG_ENDIAN =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
    private static final long NOT_ASCII = 0x8080808080808080L;

    private static final int MAX_VARINT_BYTES = 10;

    /// How deep messages may be nested, which is what protobuf parsers allow. It keeps a hostile request from
    /// overflowing the stack.
    private static final int MAX_DEPTH = 100;

    /// How many keys are remembered. A power of two.
    private static final int KEYS = 128;

    private final byte[] bytes;
    private final int end;
    private int position;
    /// Where the current message ends.
    private int limit;
    private int depth;

    /// Where in `bytes` the keys are that were read before, and their text.
    private int[] keyPositions = {};
    private String[] keys = {};

    /// The last trace id. The spans of a trace mostly come together, and then share it.
    private TraceId traceId = TraceId.NONE;

    WireReader(WireBytes message) {
        this.bytes = message.array();
        this.position = message.offset();
        this.end = message.offset() + message.size();
        this.limit = end;
    }

    /// Reads the tag of the next field, or returns 0 at the end of the message.
    int tag() {
        if (position == limit) {
            return 0;
        }
        var tag = varint32();
        if (WireType.number(tag) == 0) {
            throw new MalformedMessageException("a field has the number 0");
        }
        return tag;
    }

    /// Moves on to the next field with this tag, and passes over all others.
    ///
    /// @return whether the current message has one more. Its value is to be read or skipped next.
    boolean find(int wanted) {
        for (var tag = tag(); tag != 0; tag = tag()) {
            if (tag == wanted) {
                return true;
            }
            skip(tag);
        }
        return false;
    }

    /// Where what is read next starts.
    int position() {
        return position;
    }

    /// Goes to a value whose [#position] is known, outside of any message.
    void moveTo(int position) {
        this.position = position;
        limit = end;
        depth = 0;
    }

    long varint() {
        // Most take one byte.
        if (position < limit && bytes[position] >= 0) {
            return bytes[position++];
        }
        var value = 0L;
        for (var shift = 0; shift < 7 * MAX_VARINT_BYTES; shift += 7) {
            if (position == limit) {
                throw truncated();
            }
            var next = bytes[position++];
            value |= (long) (next & 0x7f) << shift;
            if (next >= 0) {
                return value;
            }
        }
        throw new MalformedMessageException("a number takes more than " + MAX_VARINT_BYTES + " bytes");
    }

    int varint32() {
        return (int) varint();
    }

    /// Reads a signed number that is written so that small negative ones are short.
    int zigZag32() {
        var value = varint32();
        return value >>> 1 ^ -(value & 1);
    }

    boolean bool() {
        return varint() != 0;
    }

    int fixed32() {
        return (int) INT.get(bytes, advance(Integer.BYTES));
    }

    long fixed64() {
        return (long) LONG.get(bytes, advance(Long.BYTES));
    }

    double float64() {
        return Double.longBitsToDouble(fixed64());
    }

    /// Reads the numbers of a repeated field, and adds them to those it had before. They are written either together or
    /// each on its own.
    LongValues.Builder fixed64s(int tag, LongValues.@Nullable Builder numbers) {
        if (WireType.of(tag) != WireType.LENGTH_DELIMITED) {
            return (numbers == null ? LongValues.builder(1) : numbers).add(fixed64());
        }
        var length = length();
        var all = numbers == null ? LongValues.builder(length / Long.BYTES) : numbers;
        var outer = narrow(length);
        while (position < limit) {
            all.add(fixed64());
        }
        limit = outer;
        return all;
    }

    /// As [#fixed64s].
    DoubleValues.Builder float64s(int tag, DoubleValues.@Nullable Builder numbers) {
        if (WireType.of(tag) != WireType.LENGTH_DELIMITED) {
            return (numbers == null ? DoubleValues.builder(1) : numbers).add(float64());
        }
        var length = length();
        var all = numbers == null ? DoubleValues.builder(length / Double.BYTES) : numbers;
        var outer = narrow(length);
        while (position < limit) {
            all.add(float64());
        }
        limit = outer;
        return all;
    }

    /// As [#fixed64s].
    LongValues.Builder varints(int tag, LongValues.@Nullable Builder numbers) {
        if (WireType.of(tag) != WireType.LENGTH_DELIMITED) {
            return (numbers == null ? LongValues.builder(1) : numbers).add(varint());
        }
        var length = length();
        var all = numbers == null ? LongValues.builder(countVarints(length)) : numbers;
        var outer = narrow(length);
        while (position < limit) {
            all.add(varint());
        }
        limit = outer;
        return all;
    }

    /// As [#fixed64s].
    IntArray varint32s(int tag, @Nullable IntArray numbers) {
        var all = numbers == null ? new IntArray() : numbers;
        if (WireType.of(tag) != WireType.LENGTH_DELIMITED) {
            all.add(varint32());
            return all;
        }
        var outer = narrow(length());
        while (position < limit) {
            all.add(varint32());
        }
        limit = outer;
        return all;
    }

    /// How many numbers the next `length` bytes contain. The last byte of each is the one that is not negative.
    private int countVarints(int length) {
        var count = 0;
        for (var i = position; i < position + length; i++) {
            count += ~bytes[i] >>> Integer.SIZE - 1;
        }
        return count;
    }

    TraceId traceId() {
        if (!id("traceId", 2 * Long.BYTES)) {
            return TraceId.NONE;
        }
        var high = bigEndian64();
        var low = bigEndian64();
        if (traceId.high() != high || traceId.low() != low) {
            traceId = new TraceId(high, low);
        }
        return traceId;
    }

    SpanId spanId() {
        return id("spanId", Long.BYTES) ? new SpanId(bigEndian64()) : SpanId.NONE;
    }

    ProfileId profileId() {
        return id("profileId", 2 * Long.BYTES) ? new ProfileId(bigEndian64(), bigEndian64()) : ProfileId.NONE;
    }

    /// Reads the length of an id.
    ///
    /// @return whether there is one, whose bytes are to be read next
    private boolean id(String name, int expected) {
        var length = length();
        if (length != 0 && length != expected) {
            throw new IllegalArgumentException(
                    name + " must be " + expected + " bytes (or empty), got " + length);
        }
        return length != 0;
    }

    private long bigEndian64() {
        return (long) LONG_BIG_ENDIAN.get(bytes, advance(Long.BYTES));
    }

    byte[] bytes() {
        var length = length();
        var from = advance(length);
        return Arrays.copyOfRange(bytes, from, from + length);
    }

    String string() {
        var length = length();
        return string(advance(length), length);
    }

    private String string(int from, int length) {
        if (length == 0) {
            return "";
        }
        var text = new String(bytes, from, length, StandardCharsets.UTF_8);
        // What cannot be decoded turns into this character, which may also be there by right.
        if (text.indexOf('\uFFFD') >= 0) {
            requireUtf8(from, from + length);
        }
        return text;
    }

    /// Reads a string that probably occurred before, such as the key of an attribute, and then returns the same object
    /// if it did.
    String key() {
        var length = length();
        var from = advance(length);
        if (length == 0) {
            return "";
        }
        if (keys.length == 0) {
            keyPositions = new int[KEYS];
            keys = new String[KEYS];
        }
        var slot = (length * 31 + bytes[from + length - 1] * 7 + bytes[from + length / 2]) & KEYS - 1;
        var known = keys[slot];
        if (known != null) {
            var before = keyPositions[slot];
            // The length of the text is that of its bytes only for ASCII. Other keys are read every time.
            if (known.length() == length
                    && before + length <= bytes.length
                    && Arrays.equals(bytes, before, before + length, bytes, from, from + length)) {
                return known;
            }
        }
        var key = string(from, length);
        if (key.length() == length) {
            keys[slot] = key;
            keyPositions[slot] = from;
        }
        return key;
    }

    /// Passes over a string.
    ///
    /// @throws MalformedMessageException when it is not valid UTF-8
    void checkString() {
        var length = length();
        var from = advance(length);
        requireUtf8(from, from + length);
    }

    /// Passes over numbers that are written together, each checked to be one.
    ///
    /// @param wireType what each would have on its own
    void checkPacked(int wireType) {
        var length = length();
        if (wireType == WireType.VARINT) {
            var outer = narrow(length);
            while (position < limit) {
                varint();
            }
            limit = outer;
        } else {
            advance(length);
            if (length % (wireType == WireType.FIXED64 ? Long.BYTES : Integer.BYTES) != 0) {
                throw truncated();
            }
        }
    }

    /// Enters the message or the packed numbers that a tag was read for. The fields that are read next are its own.
    ///
    /// @return what to pass to [#leave] once [#tag] has returned 0 or [#hasMore] false
    int enter() {
        if (++depth > MAX_DEPTH) {
            throw tooDeep();
        }
        return narrow(length());
    }

    void leave(int outer) {
        depth--;
        limit = outer;
    }

    /// Whether the current message goes on.
    boolean hasMore() {
        return position < limit;
    }

    /// How many bytes the current message still has.
    int remaining() {
        return limit - position;
    }

    /// Goes to the end of the current message.
    void skipRemaining() {
        position = limit;
    }

    private int narrow(int length) {
        var outer = limit;
        limit = position + length;
        return outer;
    }

    /// Passes over the value of a field.
    void skip(int tag) {
        switch (WireType.of(tag)) {
            case WireType.VARINT -> varint();
            case WireType.FIXED64 -> advance(Long.BYTES);
            case WireType.LENGTH_DELIMITED -> advance(length());
            case WireType.START_GROUP -> skipGroup(WireType.number(tag));
            case WireType.FIXED32 -> advance(Integer.BYTES);
            case WireType.END_GROUP -> throw new MalformedMessageException("a group ends that did not start");
            default -> throw new MalformedMessageException("a field has the unknown wire type " + WireType.of(tag));
        }
    }

    private void skipGroup(int number) {
        if (++depth > MAX_DEPTH) {
            throw tooDeep();
        }
        var tag = tag();
        while (tag != WireType.tag(number, WireType.END_GROUP)) {
            if (tag == 0) {
                throw new MalformedMessageException("a group does not end");
            }
            skip(tag);
            tag = tag();
        }
        depth--;
    }

    /// Reads the length of a value that lies within the current message.
    private int length() {
        var length = varint32();
        if (length < 0) {
            throw new MalformedMessageException("a length is negative");
        }
        if (length > limit - position) {
            throw truncated();
        }
        return length;
    }

    /// Moves on, and returns where this was before.
    private int advance(int length) {
        if (length > limit - position) {
            throw truncated();
        }
        var from = position;
        position += length;
        return from;
    }

    /// Checks for what the standard allows: the shortest form of every character, no surrogates, and nothing above
    /// U+10FFFF.
    private void requireUtf8(int from, int to) {
        var i = from;
        while (to - i >= Long.BYTES && isAscii(i)) {
            i += Long.BYTES;
        }
        // What is left is looked at together with some that has been.
        if (to - i < Long.BYTES && to - from >= Long.BYTES && isAscii(to - Long.BYTES)) {
            return;
        }
        while (i < to) {
            var first = bytes[i++] & 0xff;
            if (first < 0x80) {
                continue;
            }
            var following = first < 0xe0 ? 1 : first < 0xf0 ? 2 : 3;
            if (first < 0xc2 || first > 0xf4 || to - i < following) {
                throw notUtf8();
            }
            var second = bytes[i] & 0xff;
            var least = first == 0xe0 ? 0xa0 : first == 0xf0 ? 0x90 : 0x80;
            var most = first == 0xed ? 0x9f : first == 0xf4 ? 0x8f : 0xbf;
            if (second < least || second > most) {
                throw notUtf8();
            }
            for (var end = i + following; ++i < end; ) {
                if ((bytes[i] & 0xc0) != 0x80) {
                    throw notUtf8();
                }
            }
        }
    }

    /// Whether each of eight bytes is an ASCII character.
    private boolean isAscii(int from) {
        return ((long) LONG.get(bytes, from) & NOT_ASCII) == 0;
    }

    private static MalformedMessageException notUtf8() {
        return new MalformedMessageException("a string is not valid UTF-8");
    }

    private static MalformedMessageException truncated() {
        return new MalformedMessageException("a message ends in the middle of a field");
    }

    private static MalformedMessageException tooDeep() {
        return new MalformedMessageException("messages are nested more than " + MAX_DEPTH + " deep");
    }
}
