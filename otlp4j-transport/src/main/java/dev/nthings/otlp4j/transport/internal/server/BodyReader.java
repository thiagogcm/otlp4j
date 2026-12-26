package dev.nthings.otlp4j.transport.internal.server;

import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;

/// Reads the body of a request into an array of exactly its size, since the body may be kept for as long as its
/// telemetry waits.
final class BodyReader {

    /// The body is larger than one may be.
    static final class TooLargeException extends IOException {

        private TooLargeException(int max) {
            super("the request body exceeds " + max + " bytes");
        }
    }

    private static final int UNKNOWN_SIZE_BYTES = 16 * 1024;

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
        var body = new byte[0];
        if (expected > 0) {
            var size = Math.min(expected, max);
            permit.reserve(size);
            body = new byte[(int) size];
        }
        var size = 0;
        while (true) {
            if (size == body.length) {
                var next = in.read();
                if (next == -1) {
                    return body;
                }
                if (size == max) {
                    throw new TooLargeException(max);
                }
                permit.reserve(size + 1L);
                body = Arrays.copyOf(body, (int) Math.min(max, Math.max(UNKNOWN_SIZE_BYTES, 2L * size)));
                body[size++] = (byte) next;
                continue;
            }
            var count = in.read(body, size, Math.min(STEP_BYTES, body.length - size));
            if (count == -1) {
                return Arrays.copyOf(body, size);
            }
            size += count;
            permit.reserve(size);
        }
    }
}
