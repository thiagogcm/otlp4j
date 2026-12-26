package dev.nthings.otlp4j.transport.internal.protocol;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Objects;
import java.util.zip.CRC32;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;
import java.util.zip.ZipException;
import org.jspecify.annotations.Nullable;

/// Decompresses gzip (RFC 1952), one member or several in a row, as [java.util.zip.GZIPInputStream] does. It uses the
/// state of zlib and the input buffer of an earlier one again, and that buffer is large enough for most requests.
///
/// Closing it gives them back, so whoever creates one has to close it. Not thread-safe.
public final class GzipDecoder extends InputStream {

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

    /// The most bytes that one byte of deflated data can stand for.
    private static final int MAX_RATIO = 1032;

    /// Telemetry compresses well below this ratio.
    private static final int PLAUSIBLE_RATIO = 32;
    private static final long ALWAYS_PLAUSIBLE_BYTES = 256 * 1024;

    private static final int FIRST_BYTE = 0x1f;
    private static final int SECOND_BYTE = 0x8b;
    private static final int DEFLATED = 8;

    private static final int HAS_CRC = 2;
    private static final int HAS_EXTRA = 4;
    private static final int HAS_NAME = 8;
    private static final int HAS_COMMENT = 16;

    /// What decoding needs and the next decoder can use again.
    private static final class State {

        private static final int INPUT_BYTES = 16 * 1024;

        final Inflater inflater = new Inflater(true);
        final CRC32 crc = new CRC32();
        final byte[] input = new byte[INPUT_BYTES];
    }

    private static final Idle<State> STATES = new Idle<>(State::new, state -> state.inflater.end());

    private final InputStream in;
    /// Taken for the first read and given back by [#close].
    private @Nullable State state;
    private boolean closed;
    /// The input that has been read and not used is between these.
    private int next;
    private int limit;
    private boolean ended;

    /// Reads nothing yet, so what is wrong with `in` shows in the first read.
    public GzipDecoder(InputStream in) {
        this.in = in;
    }

    /// How large an array to start with for a message that is one member. This is the decompressed size that its end
    /// states, but whoever sent it can state anything. So it is never more than the message could decompress to, nor
    /// than what telemetry usually does, unless that is little anyway.
    public static long expectedSize(byte[] message) {
        if (message.length < Integer.BYTES) {
            return 0;
        }
        var stated = Integer.toUnsignedLong((int) INT.get(message, message.length - Integer.BYTES));
        var plausible = Math.max(ALWAYS_PLAUSIBLE_BYTES, (long) message.length * PLAUSIBLE_RATIO);
        return Math.min(stated, Math.min(plausible, (long) message.length * MAX_RATIO));
    }

    @Override
    public int read() throws IOException {
        var one = new byte[1];
        return read(one, 0, 1) == -1 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] into, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, into.length);
        if (closed) {
            throw new IOException("the stream is closed");
        }
        if (length == 0) {
            return 0;
        }
        var state = this.state;
        if (state == null) {
            state = STATES.take();
            this.state = state;
            startMember(state);
        }
        while (!ended) {
            var count = inflate(state, into, offset, length);
            if (count > 0) {
                state.crc.update(into, offset, count);
                return count;
            }
            if (state.inflater.finished()) {
                endMember(state);
                ended = !startNextMember(state);
            } else if (state.inflater.needsDictionary()) {
                throw new ZipException("the compressed data needs a dictionary");
            } else {
                if (next == limit && !fill(state)) {
                    throw new EOFException("the compressed data ends too early");
                }
                state.inflater.setInput(state.input, next, limit - next);
                next = limit;
            }
        }
        return -1;
    }

    private static int inflate(State state, byte[] into, int offset, int length) throws ZipException {
        try {
            return state.inflater.inflate(into, offset, length);
        } catch (DataFormatException malformed) {
            throw new ZipException(Objects.requireNonNullElse(malformed.getMessage(), "invalid compressed data"));
        }
    }

    /// Goes on with the next member. What follows a member and is not one is ignored.
    ///
    /// @return false when there is none
    private boolean startNextMember(State state) throws IOException {
        if (next == limit && !fill(state)) {
            return false;
        }
        try {
            startMember(state);
            return true;
        } catch (ZipException | EOFException other) {
            return false;
        }
    }

    /// Reads the header of a member.
    private void startMember(State state) throws IOException {
        if (nextByte(state) != FIRST_BYTE || nextByte(state) != SECOND_BYTE) {
            throw new ZipException("not in gzip format");
        }
        if (nextByte(state) != DEFLATED) {
            throw new ZipException("unsupported compression method");
        }
        var flags = nextByte(state);
        skip(state, 4 + 1 + 1);
        if ((flags & HAS_EXTRA) != 0) {
            skip(state, nextByte(state) | nextByte(state) << 8);
        }
        if ((flags & HAS_NAME) != 0) {
            skipText(state);
        }
        if ((flags & HAS_COMMENT) != 0) {
            skipText(state);
        }
        if ((flags & HAS_CRC) != 0) {
            skip(state, 2);
        }
        state.inflater.reset();
        state.crc.reset();
    }

    /// Checks the data of a member against its trailer.
    private void endMember(State state) throws IOException {
        // The inflater was given more than the member.
        next = limit - state.inflater.getRemaining();
        if (nextInt(state) != (int) state.crc.getValue() || nextInt(state) != (int) state.inflater.getBytesWritten()) {
            throw new ZipException("the decompressed data does not match its checksum");
        }
    }

    private int nextInt(State state) throws IOException {
        return nextByte(state) | nextByte(state) << 8 | nextByte(state) << 16 | nextByte(state) << 24;
    }

    private int nextByte(State state) throws IOException {
        if (next == limit && !fill(state)) {
            throw new EOFException("the compressed data ends too early");
        }
        return state.input[next++] & 0xff;
    }

    private void skip(State state, int count) throws IOException {
        for (var i = 0; i < count; i++) {
            nextByte(state);
        }
    }

    private void skipText(State state) throws IOException {
        while (nextByte(state) != 0) {
            // It is of no use here.
        }
    }

    private boolean fill(State state) throws IOException {
        var count = in.read(state.input, 0, state.input.length);
        next = 0;
        limit = Math.max(count, 0);
        return count > 0;
    }

    @Override
    public void close() throws IOException {
        closed = true;
        var state = this.state;
        if (state != null) {
            this.state = null;
            state.inflater.reset();
            state.crc.reset();
            STATES.giveBack(state);
        }
        in.close();
    }
}
