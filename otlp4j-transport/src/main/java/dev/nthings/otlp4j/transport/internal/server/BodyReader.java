package dev.nthings.otlp4j.transport.internal.server;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

/// Reads the body of a request into an array of exactly its size, since the body may be kept for as long as its
/// telemetry waits.
final class BodyReader {

    /// The body is larger than one may be.
    static final class TooLargeException extends IOException {

        private TooLargeException(int max) {
            super("the request body exceeds " + max + " bytes");
        }
    }

    private static final int FIRST_CHUNK_BYTES = 16 * 1024;

    /// The most that is read before the receiver checks again whether it has room.
    private static final int STEP_BYTES = 64 * 1024;

    private BodyReader() {}

    /// Reads `in` to its end.
    ///
    /// @param permit   reserves room for the body before there is an array for it
    /// @param expected the size of the body, which is read without a copy when that is right, or 0 when it is unknown
    /// @param max      the largest size
    /// @throws AtCapacityException when the receiver has no room for the body
    static byte[] read(InputStream in, AdmissionControl.Permit permit, long expected, int max) throws IOException {
        var chunk = new byte[0];
        if (expected > 0) {
            var size = Math.min(expected, max);
            permit.reserve(size);
            chunk = new byte[(int) size];
        }
        // Those that are full. They are put together only at the end, because growing one array copies it many times.
        var full = new ArrayList<byte[]>();
        var size = 0;
        var used = 0;
        while (true) {
            if (used == chunk.length) {
                var next = in.read();
                if (next == -1) {
                    return full.isEmpty() ? chunk : joined(full, chunk, used, size);
                }
                if (size == max) {
                    throw new TooLargeException(max);
                }
                permit.reserve(size + 1L);
                if (used > 0) {
                    full.add(chunk);
                }
                chunk = new byte[Math.min(max - size, Math.clamp(size, FIRST_CHUNK_BYTES, STEP_BYTES))];
                chunk[0] = (byte) next;
                used = 1;
                size++;
                continue;
            }
            var count = in.read(chunk, used, Math.min(STEP_BYTES, chunk.length - used));
            if (count == -1) {
                return joined(full, chunk, used, size);
            }
            used += count;
            size += count;
            permit.reserve(size);
        }
    }

    private static byte[] joined(List<byte[]> full, byte[] last, int used, int size) {
        var body = new byte[size];
        var end = 0;
        for (var chunk : full) {
            System.arraycopy(chunk, 0, body, end, chunk.length);
            end += chunk.length;
        }
        System.arraycopy(last, 0, body, end, used);
        return body;
    }
}
