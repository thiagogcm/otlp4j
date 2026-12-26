package dev.nthings.otlp4j.transport.internal.protocol;

import dev.nthings.otlp4j.codec.WireBytes;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.zip.CRC32;
import java.util.zip.Deflater;

/// Compresses messages as gzip (RFC 1952).
///
/// Unlike [java.util.zip.GZIPOutputStream], it uses the state of zlib again, which takes a quarter of a megabyte, and
/// writes into one array that is about as large as the result.
///
/// Thread-safe.
public final class GzipEncoder {

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

    /// The deflate method, and nothing said about the file, its time or the system.
    private static final byte[] HEADER = {0x1f, (byte) 0x8b, Deflater.DEFLATED, 0, 0, 0, 0, 0, 0, (byte) 0xff};
    private static final int TRAILER_BYTES = 8;

    /// Encoded telemetry shrinks to a third or less. An array that turns out too small grows.
    private static final int EXPECTED_RATIO = 3;
    private static final int SMALLEST_OUTPUT = 256;

    /// The most that one call into zlib writes. The garbage collector cannot move the arrays during the call, and some
    /// collectors wait for its end.
    private static final int STEP_BYTES = 64 * 1024;

    /// Shared across exporters of the same level so that opening many does not multiply off-heap zlib state.
    private static final Idle<Deflater>[] BY_LEVEL = pools();

    private final Idle<Deflater> deflaters;

    /// @param level from 1 for the fastest compression to 9 for the smallest result
    public GzipEncoder(int level) {
        if (level < Deflater.BEST_SPEED || level > Deflater.BEST_COMPRESSION) {
            throw new IllegalArgumentException("compression level must be between 1 and 9: " + level);
        }
        this.deflaters = BY_LEVEL[level - 1];
    }

    @SuppressWarnings("unchecked")
    private static Idle<Deflater>[] pools() {
        Idle<Deflater>[] pools = new Idle[Deflater.BEST_COMPRESSION];
        for (var i = 0; i < pools.length; i++) {
            var level = i + 1;
            pools[i] = new Idle<>(() -> new Deflater(level, true), Deflater::end);
        }
        return pools;
    }

    public WireBytes encode(WireBytes message) {
        var deflater = deflaters.take();
        try {
            return encode(message, deflater);
        } finally {
            deflater.reset();
            deflaters.giveBack(deflater);
        }
    }

    private static WireBytes encode(WireBytes message, Deflater deflater) {
        var out = Arrays.copyOf(HEADER, Math.max(SMALLEST_OUTPUT, message.size() / EXPECTED_RATIO));
        var end = HEADER.length;
        deflater.setInput(message.array(), message.offset(), message.size());
        deflater.finish();
        while (!deflater.finished()) {
            if (end == out.length) {
                out = Arrays.copyOf(out, Math.addExact(out.length, out.length >> 1));
            }
            end += deflater.deflate(out, end, Math.min(STEP_BYTES, out.length - end));
        }
        var length = Math.addExact(end, TRAILER_BYTES);
        // Kept for as long as the export is attempted, so without much room to spare.
        if (length > out.length || length < out.length / 2) {
            out = Arrays.copyOf(out, length);
        }
        var crc = new CRC32();
        crc.update(message.array(), message.offset(), message.size());
        INT.set(out, end, (int) crc.getValue());
        INT.set(out, end + Integer.BYTES, message.size());
        return WireBytes.of(out, length);
    }
}
